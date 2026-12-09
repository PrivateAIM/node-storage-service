import string
import uuid
import os

from flame_hub.types import AnalysisBucketType
from minio import S3Error
import pytest
from starlette import status

from project import crud
from project.dependencies import get_ecdh_private_key
from project.routers.local import (
    is_valid_tag,
    LocalUploadResponse,
    LocalTagListResponse,
    LocalTaggedResultListResponse,
)
from project.routers.intermediate import IntermediateUploadResponse
from tests.common.auth import BearerAuth, issue_client_access_token
from tests.common.helpers import (
    next_random_bytes,
    eventually,
    next_prefixed_name,
    next_random_string,
    get_bucket_file,
    temporarily_change_dependency,
    get_analysis_client_id,
)
from tests.common.rest import wrap_bytes_for_request, detail_of
from tests.common.env import hub_adapter_client_id

pytestmark = pytest.mark.live

_tag_test_cases = [
    ("", False),
    (" ", False),
    ("-", False),
    ("--", False),
    ("-ab", False),
    ("ab-", False),
    ("-0", False),
    ("0-", False),
    (" -a", False),
    ("a- ", False),
    ("a", True),
    ("0", True),
    ("aa", True),
    ("00", True),
    ("a0", True),
    ("0a", True),
    ("result1", True),
    ("result-1", True),
    ("result--1", True),
    ("a" + "-" * 30 + "a", True),
    ("a" + "-" * 31 + "a", False),
    ("a" * 33, False),
]


@pytest.mark.parametrize("pattern,expected", _tag_test_cases)
def test_is_valid_tag(pattern, expected):
    assert is_valid_tag(pattern) == expected


def test_200_create_tagged_upload(
    test_client,
    rng,
    analysis_id,
    analysis_client_id,
    project_id,
    core_client,
    s3,
    postgres,
):
    # use global random here to generate different tags for each run
    tag = next_random_string(charset=string.ascii_lowercase)
    filename = str(uuid.uuid4())
    blob = next_random_bytes(rng)
    auth = BearerAuth(issue_client_access_token(analysis_client_id))

    bucket = os.environ.get("S3__BUCKET", "flame")
    n_objects = len(list(s3.list_objects(bucket, prefix=f"local/{project_id}/", recursive=True)))
    with postgres.atomic():
        n_results = len(crud.Result.select())
        n_tags = len(crud.Tag.select())
        n_tagged_results = len(crud.TaggedResult.select())

    r = test_client.put(
        "/local",
        auth=auth,
        files=wrap_bytes_for_request(blob, file_name=filename),
        data={"tag": tag},
    )

    assert r.status_code == status.HTTP_200_OK

    model = LocalUploadResponse(**r.json())
    result_url = model.url

    # Check that there is exactly one new object inside the S3 bucket and one new entry in each of the database tables.
    assert len(list(s3.list_objects(bucket, prefix=f"local/{project_id}/", recursive=True))) == n_objects + 1
    with postgres.atomic():
        assert len(crud.Result.select()) == n_results + 1
        assert len(crud.Tag.select()) == n_tags + 1
        assert len(crud.TaggedResult.select()) == n_tagged_results + 1

        new_results = crud.Result.select().where(crud.Result.client_id == analysis_id)
        assert len(new_results) == 1
        assert str(new_results[0].object_id) == str(result_url).split("/")[-1]
        assert new_results[0].filename == filename

        new_tags = crud.Tag.select().where(crud.Tag.project_id == project_id)
        assert len(new_tags) == 1
        assert new_tags[0].tag_name == tag

    r = test_client.get(
        "/local/tags",
        auth=auth,
    )

    assert r.status_code == status.HTTP_200_OK
    model = LocalTagListResponse(**r.json())
    assert any(tag_obj.name == tag for tag_obj in model.tags)

    r = test_client.get(
        f"/local/tags/{tag}",
        auth=auth,
    )

    assert r.status_code == status.HTTP_200_OK
    model = LocalTaggedResultListResponse(**r.json())

    tagged_result = model.results.pop()
    assert len(model.results) == 0  # check that it is empty after pop()

    assert tagged_result.url == result_url
    assert tagged_result.filename == filename


def test_403_submit_tagged(test_client, rng):
    rand_uuid = str(uuid.uuid4())
    blob = next_random_bytes(rng)

    r = test_client.put(
        "/local",
        auth=BearerAuth(issue_client_access_token(rand_uuid)),
        files=wrap_bytes_for_request(blob),
        data={"tag": "foobar"},
    )

    assert r.status_code == status.HTTP_403_FORBIDDEN
    assert detail_of(r) == "Token is not associated with an analysis"


def test_400_invalid_tag(test_client, rng, analysis_client_id):
    # Create a random invalid tag.
    tag = next_random_string(charset=string.ascii_lowercase) + "-"
    filename = str(uuid.uuid4())
    blob = next_random_bytes(rng)
    auth = BearerAuth(issue_client_access_token(analysis_client_id))

    r = test_client.put(
        "/local",
        auth=auth,
        files=wrap_bytes_for_request(blob, file_name=filename),
        data={"tag": tag},
    )

    assert r.status_code == status.HTTP_400_BAD_REQUEST
    assert detail_of(r) == f"Invalid tag `{tag}`"


def test_403_get_tags(test_client):
    rand_uuid = str(uuid.uuid4())

    r = test_client.get(
        "/local/tags",
        auth=BearerAuth(issue_client_access_token(rand_uuid)),
    )

    assert r.status_code == status.HTTP_403_FORBIDDEN
    assert detail_of(r) == "Token is not associated with an analysis"


def test_403_get_results_by_tag(test_client):
    rand_uuid = str(uuid.uuid4())

    r = test_client.get(
        # tag doesn't really matter here bc analysis check happens before everything else
        "/local/tags/foobar",
        auth=BearerAuth(issue_client_access_token(rand_uuid)),
    )

    assert r.status_code == status.HTTP_403_FORBIDDEN
    assert detail_of(r) == "Token is not associated with an analysis"


def test_200_delete_tagged_results(test_client, core_client_pwd_auth, rng, s3, postgres):
    core_client = core_client_pwd_auth
    project = core_client.create_project(name=next_prefixed_name())
    analysis = core_client.create_analysis(project_id=project.id, name=next_prefixed_name())

    def _project_and_analysis_exist():
        return core_client.get_project(project.id) is not None and core_client.get_analysis(analysis.id) is not None

    assert eventually(_project_and_analysis_exist)

    blob = next_random_bytes(rng)
    tag = next_random_string(charset=string.ascii_lowercase)
    test_client.put(
        "/local",
        auth=BearerAuth(issue_client_access_token(get_analysis_client_id(core_client, analysis.id))),
        files=wrap_bytes_for_request(blob),
        data={"tag": tag},
    )

    core_client.delete_analysis(analysis.id)
    core_client.delete_project(project.id)

    r = test_client.delete(
        "/local",
        auth=BearerAuth(issue_client_access_token(hub_adapter_client_id())),
        params={"project_id": project.id},
    )

    assert r.status_code == status.HTTP_200_OK

    bucket = os.environ.get("S3__BUCKET", "flame")
    assert len(list(s3.list_objects(bucket, prefix=f"local/{project.id}/", recursive=True))) == 0

    with pytest.raises(S3Error) as e:
        s3.get_object(bucket, f"local/{project.id}/")

    assert "The specified key does not exist." in str(e.value)

    with postgres.atomic():
        assert len(crud.Result.select().where(crud.Result.client_id == analysis.id)) == 0
        assert len(crud.Tag.select().where(crud.Tag.project_id == project.id)) == 0


def test_tag_existing_object(test_client, s3_object, project_id, analysis_id, analysis_client_id, postgres):
    object_id = s3_object.object_name.split("/")[-1]
    filename = next_random_string()
    tag_name = next_random_string(charset=string.ascii_lowercase)

    r = test_client.post(
        "/local/tags",
        auth=BearerAuth(issue_client_access_token(analysis_client_id)),
        params={"tag_name": tag_name, "object_id": object_id, "filename": filename},
    )

    assert r.status_code == status.HTTP_200_OK
    with postgres.atomic():
        results = crud.Result.select().where(
            (crud.Result.object_id == object_id) & (crud.Result.client_id == analysis_id)
        )
        assert len(results) == 1
        assert results[0].filename == filename
        tags = crud.Tag.select().where((crud.Tag.project_id == project_id) & (crud.Tag.tag_name == tag_name))
        assert len(tags) == 1

        # For the next test.
        n_results = crud.Result.select().count()
        n_tags = crud.Tag.select().count()
        n_tagged_results = crud.TaggedResult.select().count()

    # The same request should not produce new database entries.
    r = test_client.post(
        "/local/tags",
        auth=BearerAuth(issue_client_access_token(analysis_client_id)),
        params={"tag_name": tag_name, "object_id": object_id, "filename": filename},
    )

    assert r.status_code == status.HTTP_200_OK
    with postgres.atomic():
        assert n_results == crud.Result.select().count()
        assert n_tags == crud.Tag.select().count()
        assert n_tagged_results == crud.TaggedResult.select().count()

    # There is already an entry with object_id and analysis_id, but with a different filename. Since this produces a
    # database integrity error, a bad request should be returned.
    new_filename = next_random_string()
    r = test_client.post(
        "/local/tags",
        auth=BearerAuth(issue_client_access_token(analysis_client_id)),
        params={"tag_name": tag_name, "object_id": object_id, "filename": new_filename},
    )

    assert r.status_code == status.HTTP_400_BAD_REQUEST
    assert detail_of(r) == (
        f"The object ID {object_id} is already persisted for analysis {analysis_id}, but with a different filename "
        f"than {new_filename}."
    )


def test_200_upload_local_file(
    test_client,
    core_client,
    storage_client,
    rng,
    analysis_id,
    analysis_client_id,
    this_node,
    remote_node_and_private_key,
):
    blob = next_random_bytes(rng)
    tag_name = next_random_string(charset=string.ascii_lowercase)
    filename = next_random_string()
    r = test_client.put(
        "/local",
        auth=BearerAuth(issue_client_access_token(analysis_client_id)),
        files=wrap_bytes_for_request(blob, file_name=filename),
        data={"tag": tag_name},
    )

    assert r.status_code == status.HTTP_200_OK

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

    assert r.status_code == status.HTTP_200_OK

    model = IntermediateUploadResponse(**r.json())

    file = get_bucket_file(core_client, storage_client, analysis_id, AnalysisBucketType.TEMP)

    assert file.path == filename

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


def test_200_delete_local_file(test_client, rng, analysis_client_id, postgres, s3, s3_bucket, project_id):
    blob = next_random_bytes(rng)
    tag_name = next_random_string(charset=string.ascii_lowercase)
    filename = next_random_string()
    r = test_client.put(
        "/local",
        auth=BearerAuth(issue_client_access_token(analysis_client_id)),
        files=wrap_bytes_for_request(blob, file_name=filename),
        data={"tag": tag_name},
    )

    assert r.status_code == status.HTTP_200_OK

    model = LocalUploadResponse(**r.json())

    r = test_client.delete(
        f"/local/{model.object_id}",
        auth=BearerAuth(issue_client_access_token(analysis_client_id)),
    )

    assert r.status_code == status.HTTP_200_OK

    with pytest.raises(S3Error) as e:
        s3.stat_object(s3_bucket, f"local/{project_id}/{model.object_id}")

    assert e.value.code == "NoSuchKey"

    with postgres.atomic():
        assert len(crud.Result.select().where(crud.Result.object_id == str(model.object_id))) == 0
