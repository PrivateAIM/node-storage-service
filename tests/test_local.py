import os
import random
import uuid

from flame_hub.types import AnalysisBucketType
from minio import S3Error
from starlette import status
import pytest

from project import crud
from project.dependencies import get_ecdh_private_key
from project.routers.local import (
    LocalUploadResponse,
    ProjectMetadata,
)
from project.routers.intermediate import (
    IntermediateUploadResponse,
)
from tests.common.auth import BearerAuth, issue_client_access_token
from tests.common.helpers import (
    next_random_bytes,
    eventually,
    next_prefixed_name,
    get_bucket_file,
    temporarily_change_dependency,
    get_analysis_client_id,
    next_uuid,
    next_random_string,
)
from tests.common.rest import wrap_bytes_for_request, detail_of
from tests.common.env import hub_adapter_client_id


pytestmark = pytest.mark.live


def _db_snapshot(postgres):
    with postgres.atomic():
        return crud.Result.select().count(), crud.Tag.select().count(), crud.TaggedResult.select().count()


def test_200_submit_receive_from_local(
    test_client,
    rng,
    core_client,
    project_id,
    analysis_client_id,
    s3,
    postgres,
    s3_bucket,
):
    n_objects = len(list(s3.list_objects(s3_bucket, prefix=f"local/{project_id}/", recursive=True)))
    before_snapshot = _db_snapshot(postgres)

    blob = next_random_bytes(rng)
    r = test_client.put(
        "/local",
        auth=BearerAuth(issue_client_access_token(analysis_client_id)),
        files=wrap_bytes_for_request(blob),
    )

    assert r.status_code == status.HTTP_200_OK

    # Check that there is exactly one new object inside the S3 bucket and one new result in the database, but no new
    # tags or tagged results.
    assert len(list(s3.list_objects(s3_bucket, prefix=f"local/{project_id}/", recursive=True))) == n_objects + 1
    assert _db_snapshot(postgres) == (before_snapshot[0] + 1, before_snapshot[1], before_snapshot[2])

    model = LocalUploadResponse(**r.json())
    r = test_client.get(
        model.url.path,
        auth=BearerAuth(issue_client_access_token(analysis_client_id)),
    )

    assert r.status_code == status.HTTP_200_OK
    assert r.read() == blob


def test_404_unknown_oid(test_client, core_client, analysis_client_id):
    oid = uuid.uuid4()
    r = test_client.get(
        f"/local/{oid}",
        auth=BearerAuth(issue_client_access_token(analysis_client_id)),
    )

    assert r.status_code == status.HTTP_404_NOT_FOUND
    assert detail_of(r) == f"Object with ID {oid} does not exist"


def test_200_result_from_another_analysis(test_client, core_client, analysis_id_factory, rng):
    first_client_id = get_analysis_client_id(core_client, analysis_id_factory())
    second_client_id = get_analysis_client_id(core_client, analysis_id_factory())

    blob = next_random_bytes(rng)
    r = test_client.put(
        "/local",
        auth=BearerAuth(issue_client_access_token(first_client_id)),
        files=wrap_bytes_for_request(blob),
    )

    r = test_client.get(r.json()["url"], auth=BearerAuth(issue_client_access_token(second_client_id)))

    assert r.status_code == status.HTTP_200_OK
    assert r.read() == blob


def test_404_result_from_another_project(test_client, core_client, rng, project_id_factory, analysis_id_factory):
    first_client_id = get_analysis_client_id(core_client, analysis_id_factory(project_id_factory()))
    second_client_id = get_analysis_client_id(core_client, analysis_id_factory(project_id_factory()))

    blob = next_random_bytes(rng)
    r = test_client.put(
        "/local",
        auth=BearerAuth(issue_client_access_token(first_client_id)),
        files=wrap_bytes_for_request(blob),
    )

    object_id = r.json()["url"].split("/")[-1]
    r = test_client.get(r.json()["url"], auth=BearerAuth(issue_client_access_token(second_client_id)))

    assert r.status_code == status.HTTP_404_NOT_FOUND
    assert detail_of(r) == f"Object with ID {object_id} does not exist"


def test_400_delete_results(test_client, project_id, s3, postgres):
    bucket = os.environ.get("S3__BUCKET", "flame")

    n_objects = len(list(s3.list_objects(bucket, prefix=f"local/{project_id}/", recursive=True)))
    before_snapshot = _db_snapshot(postgres)

    r = test_client.delete(
        "/local",
        auth=BearerAuth(issue_client_access_token(hub_adapter_client_id())),
        params={"project_id": project_id},
    )

    assert r.status_code == status.HTTP_400_BAD_REQUEST
    assert detail_of(r) == f"Project '{project_id}' will not be deleted because it is still available on the Hub."

    # Test that nothing was deleted.
    assert len(list(s3.list_objects(bucket, prefix=f"local/{project_id}/", recursive=True))) == n_objects
    assert _db_snapshot(postgres) == before_snapshot


def test_403_delete_results(test_client, project_id, s3, postgres):
    bucket = os.environ.get("S3__BUCKET", "flame")

    n_objects = len(list(s3.list_objects(bucket, prefix=f"local/{project_id}/", recursive=True)))
    before_snapshot = _db_snapshot(postgres)

    client_id = str(uuid.uuid4())
    r = test_client.delete(
        "/local",
        auth=BearerAuth(issue_client_access_token(client_id)),
        params={"project_id": project_id},
    )

    assert r.status_code == status.HTTP_403_FORBIDDEN
    assert (
        detail_of(r) == f"Only the Hub Adapter client is allowed to delete local results, got client ID '{client_id}'."
    )

    # Test that nothing was deleted.
    assert len(list(s3.list_objects(bucket, prefix=f"local/{project_id}/", recursive=True))) == n_objects
    assert _db_snapshot(postgres) == before_snapshot


def test_200_delete_results(test_client, core_client_pwd_auth, rng, s3, s3_bucket, postgres):
    core_client = core_client_pwd_auth
    project = core_client.create_project(name=next_prefixed_name())
    analysis = core_client.create_analysis(project_id=project.id, name=next_prefixed_name())

    def _project_and_analysis_exist():
        return core_client.get_project(project.id) is not None and core_client.get_analysis(analysis.id) is not None

    assert eventually(_project_and_analysis_exist)

    blob = next_random_bytes(rng)
    test_client.put(
        "/local",
        auth=BearerAuth(issue_client_access_token(get_analysis_client_id(core_client, analysis.id))),
        files=wrap_bytes_for_request(blob),
    )

    core_client.delete_analysis(analysis.id)
    core_client.delete_project(project.id)

    before_snapshot = _db_snapshot(postgres)

    r = test_client.delete(
        "/local",
        auth=BearerAuth(issue_client_access_token(hub_adapter_client_id())),
        params={"project_id": project.id},
    )

    assert r.status_code == status.HTTP_200_OK

    assert len(list(s3.list_objects(s3_bucket, prefix=f"local/{project.id}/", recursive=True))) == 0

    with pytest.raises(S3Error) as e:
        s3.get_object(s3_bucket, f"local/{project.id}/")

    assert "The specified key does not exist." in str(e.value)

    # Untagged results should only create a result and no other rows in the database.
    assert _db_snapshot(postgres) == (before_snapshot[0] - 1, before_snapshot[1], before_snapshot[2])


@pytest.mark.parametrize("blob", [random.Random().randbytes(16), random.Random().randbytes(128)])
def test_200_upload_local_file(
    test_client,
    core_client,
    storage_client,
    blob,
    analysis_id,
    analysis_client_id,
    this_node,
    remote_node_and_private_key,
):
    filename = f"{next_random_string()}.bin"

    r = test_client.put(
        "/local",
        auth=BearerAuth(issue_client_access_token(analysis_client_id)),
        files=wrap_bytes_for_request(blob, file_name=filename),
    )

    assert r.status_code == status.HTTP_200_OK, r.text

    model = LocalUploadResponse(**r.json())

    remote_node, remote_private_key = remote_node_and_private_key
    r = test_client.put(
        "/local/upload",
        auth=BearerAuth(issue_client_access_token(analysis_client_id)),
        params={
            "object_id": model.object_id,
            "remote_node_id": str(remote_node.id),
        },
    )

    assert r.status_code == status.HTTP_200_OK, r.text

    file = get_bucket_file(core_client, storage_client, analysis_id, AnalysisBucketType.TEMP)

    assert file.path == filename

    model = IntermediateUploadResponse(**r.json())

    # Temporarily change the private key to simulate another node to be able to decrypt data.
    reset_private_key = temporarily_change_dependency(test_client, get_ecdh_private_key, lambda: remote_private_key)

    try:
        r = test_client.get(
            f"{model.url.path}?{model.url.query}",
            auth=BearerAuth(issue_client_access_token(analysis_client_id)),
        )
    finally:
        reset_private_key()

    assert r.status_code == status.HTTP_200_OK
    assert r.read() == blob


def test_200_delete_local_file(test_client, s3_object, s3, s3_bucket, analysis_client_id, project_id):
    object_id = s3_object.object_name.split("/")[-1]

    r = test_client.delete(
        f"/local/{object_id}",
        auth=BearerAuth(issue_client_access_token(analysis_client_id)),
    )

    assert r.status_code == status.HTTP_200_OK

    with pytest.raises(S3Error) as e:
        s3.stat_object(s3_bucket, f"local/{project_id}/{object_id}")

    assert e.value.code == "NoSuchKey"


def test_404_delete_local_file(test_client, analysis_client_id):
    object_id = next_uuid()

    r = test_client.delete(
        f"/local/{object_id}",
        auth=BearerAuth(issue_client_access_token(analysis_client_id)),
    )

    assert r.status_code == status.HTTP_404_NOT_FOUND
    assert detail_of(r) == f"Object with ID {object_id} does not exist"


def test_200_get_project_metadata(test_client, rng, project_id, analysis_client_id):
    files_count = random.randint(5, 15)
    total_size = 0

    for _ in range(files_count):
        size = random.randint(16, 64)
        blob = next_random_bytes(rng, n=size)
        total_size += size
        r = test_client.put(
            "/local",
            auth=BearerAuth(issue_client_access_token(analysis_client_id)),
            files=wrap_bytes_for_request(blob),
        )

        assert r.status_code == status.HTTP_200_OK

    r = test_client.get(
        "/local",
        auth=BearerAuth(issue_client_access_token(hub_adapter_client_id())),
        params={
            "project_ids": project_id,
        },
    )

    assert r.status_code == status.HTTP_200_OK, r.text

    model = ProjectMetadata(**list(r.json().values())[0])

    assert model.total_size != 0
    assert model.files_count != 0
    assert model.total_size == total_size
    assert model.files_count == files_count


def test_200_get_project_metadata_for_all_projects(test_client, project_id_factory, core_client, rng, s3, s3_bucket):
    project_id1, project_id2 = str(project_id_factory()), str(project_id_factory())

    assert project_id1 != project_id2

    analysis_id1 = str(core_client.create_analysis(project_id=project_id1).id)
    analysis_id2 = str(core_client.create_analysis(project_id=project_id2).id)

    try:
        analysis_client_id1 = get_analysis_client_id(core_client, analysis_id1)
        analysis_client_id2 = get_analysis_client_id(core_client, analysis_id2)

        files_count = random.randint(5, 15)
        total_size1, total_size2 = 0, 0

        for _ in range(files_count):
            size = random.randint(16, 64)
            blob = next_random_bytes(rng, n=size)
            total_size1 += size
            r = test_client.put(
                "/local",
                auth=BearerAuth(issue_client_access_token(analysis_client_id1)),
                files=wrap_bytes_for_request(blob),
            )

            assert r.status_code == status.HTTP_200_OK

        for _ in range(files_count):
            size = random.randint(16, 64)
            blob = next_random_bytes(rng, n=size)
            total_size2 += size
            r = test_client.put(
                "/local",
                auth=BearerAuth(issue_client_access_token(analysis_client_id2)),
                files=wrap_bytes_for_request(blob),
            )

            assert r.status_code == status.HTTP_200_OK

        r = test_client.get(
            "/local",
            auth=BearerAuth(issue_client_access_token(hub_adapter_client_id())),
        )

        assert r.status_code == status.HTTP_200_OK, r.text

        metadata = {project_id: ProjectMetadata(**d) for project_id, d in r.json().items()}

        assert len(metadata) >= 2
        assert project_id1 in metadata and project_id2 in metadata
        assert metadata[project_id1].total_size == total_size1 and metadata[project_id1].files_count == files_count
        assert metadata[project_id2].total_size == total_size2 and metadata[project_id2].files_count == files_count

        project_ids = [
            obj.object_name.removeprefix("local/").rstrip("/")
            for obj in s3.list_objects(bucket_name=s3_bucket, prefix="local/", recursive=False)
            if obj.is_dir
        ]

        assert set(project_ids) == set(metadata.keys())
    finally:
        core_client.delete_analysis(analysis_id1)
        core_client.delete_analysis(analysis_id2)


def test_200_get_project_metadata_for_non_existent_project(test_client):
    r = test_client.get(
        "/local",
        auth=BearerAuth(issue_client_access_token(hub_adapter_client_id())),
        params={
            "project_ids": next_uuid(),
        },
    )

    assert r.status_code == status.HTTP_200_OK, r.text

    model = ProjectMetadata(**list(r.json().values())[0])

    assert model.total_size == 0
    assert model.files_count == 0


def test_403_get_project_metadata(test_client):
    client_id = next_uuid()

    r = test_client.get(
        "/local",
        auth=BearerAuth(issue_client_access_token(client_id)),
        params={
            "project_ids": next_uuid(),
        },
    )

    assert r.status_code == status.HTTP_403_FORBIDDEN, r.text
    assert detail_of(r) == (
        f"Only the Hub Adapter client is allowed to delete local results, got client ID '{client_id}'."
    )
