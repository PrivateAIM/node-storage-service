import uuid

from fastapi import FastAPI
from fastapi.testclient import TestClient
from flame_hub import HubAPIError
import peewee as pw
import pytest
from starlette import status
from minio import S3Error
import time

from project import crud
from project.config import S3BucketConfig, Settings
from project.dependencies import get_storage_client, get_postgres_db, get_local_s3, get_settings
from project.server import load_pyproject, get_server_instance
from project.routers.local import LocalUploadResponse
from tests.common.auth import BearerAuth, issue_client_access_token
from tests.common.helpers import temporarily_change_dependency, next_uuid, next_random_bytes, eventually
from tests.common.rest import detail_of, wrap_bytes_for_request
from tests.common.env import hub_adapter_client_id


def test_load_pyproject():
    # should parse correctly
    _ = load_pyproject()


def test_get_server_instance():
    app = get_server_instance()

    assert isinstance(app, FastAPI)
    assert id(app) == id(get_server_instance())


@pytest.mark.live
def test_hub_api_exception_handler(monkeypatch, test_client, storage_client, analysis_client_id):
    def raise_error(*_, **__):
        raise HubAPIError(
            message="Test Error",
            request=None,
        )

    monkeypatch.setattr(storage_client, "get_bucket_file", raise_error)

    reset_storage_client = temporarily_change_dependency(test_client, get_storage_client, lambda: storage_client)

    try:
        r = test_client.get(
            f"/intermediate/{uuid.uuid4()}",
            auth=BearerAuth(issue_client_access_token(analysis_client_id)),
            params={
                "remote_node_id": str(uuid.uuid4()),
            },
        )

        assert r.status_code == status.HTTP_502_BAD_GATEWAY
        assert detail_of(r) == "Unexpected response from Hub (status code unknown): 'Test Error'."
    finally:
        reset_storage_client()


@pytest.mark.live
def test_database_exception_handler(test_client, analysis_client_id):
    def override_postgres():
        return pw.PostgresqlDatabase("test")

    old_override_postgres = test_client.app.dependency_overrides.get(get_postgres_db, None)
    test_client.app.dependency_overrides[get_postgres_db] = override_postgres

    try:
        r = test_client.get(
            "/local/tags",
            auth=BearerAuth(issue_client_access_token(analysis_client_id)),
        )

        assert r.status_code == status.HTTP_500_INTERNAL_SERVER_ERROR
        assert "Unexpected database error." == detail_of(r)
    finally:
        if old_override_postgres is None:
            test_client.app.dependency_overrides.pop(get_postgres_db)
        else:
            test_client.app.dependency_overrides[get_postgres_db] = old_override_postgres


@pytest.mark.live
def test_s3_exception_handler(monkeypatch, test_client, analysis_client_id, s3):
    def raise_error(*_, **__):
        raise S3Error(response=None, code="", message="", resource="", request_id="", host_id="")

    monkeypatch.setattr(s3, "list_objects", raise_error)

    old_override_s3 = test_client.app.dependency_overrides.get(get_local_s3, None)
    test_client.app.dependency_overrides[get_local_s3] = lambda: s3

    try:
        r = test_client.delete(
            "/local",
            auth=BearerAuth(issue_client_access_token(hub_adapter_client_id())),
            params={"project_id": next_uuid()},
        )

        assert r.status_code == status.HTTP_500_INTERNAL_SERVER_ERROR, r.text
        assert "Unexpected S3 error." == detail_of(r)
    finally:
        if old_override_s3 is None:
            test_client.app.dependency_overrides.pop(get_local_s3)
        else:
            test_client.app.dependency_overrides[get_local_s3] = old_override_s3


@pytest.mark.live
def test_cleanup_deletes_expired_results(
    monkeypatch,
    test_app,
    rng,
    project_id,
    analysis_client_id,
    postgres,
    s3,
    s3_bucket,
):
    class S3BucketConfigTemp(S3BucketConfig):
        TTL: float = 1 / 100_000  # Because TTL is interpreted as days.

    class SettingsTemp(Settings):
        s3: S3BucketConfigTemp
        cleanup_interval: float = 1 / 3_000  # Because the interval is interpreted as hours.

    monkeypatch.setattr("project.server.Settings", SettingsTemp)

    test_app.dependency_overrides[get_settings] = lambda: SettingsTemp()

    with TestClient(test_app) as test_client:
        blob = next_random_bytes(rng)
        r = test_client.put(
            "/local",
            auth=BearerAuth(issue_client_access_token(analysis_client_id)),
            files=wrap_bytes_for_request(blob),
        )

        assert r.status_code == status.HTTP_200_OK

        model = LocalUploadResponse(**r.json())

        with postgres.atomic():
            # Check database for existence.
            assert crud.Result.select().where(crud.Result.object_id == model.object_id).exists()

        # Check if file exists in S3.
        s3.stat_object(s3_bucket, f"local/{project_id}/{model.object_id}")

        def _wait_for_cleanup():
            db_deleted = not crud.Result.select().where(crud.Result.object_id == model.object_id).exists()
            try:
                s3.stat_object(s3_bucket, f"local/{project_id}/{model.object_id}")
                s3_deleted = False
            except S3Error as e:
                if e.code in ("NoSuchKey", "NoSuchObject", "NotFound"):
                    s3_deleted = True
                else:
                    s3_deleted = False

            return db_deleted and s3_deleted

        assert eventually(_wait_for_cleanup)


@pytest.mark.live
def test_cleanup_does_not_delete_unexpired_results(
    monkeypatch,
    test_app,
    rng,
    project_id,
    analysis_client_id,
    postgres,
    s3,
    s3_bucket,
):
    class SettingsTemp(Settings):
        cleanup_interval: float = 1 / 5_000  # Because the interval is interpreted as hours.

    monkeypatch.setattr("project.server.Settings", SettingsTemp)

    test_app.dependency_overrides[get_settings] = lambda: SettingsTemp()

    with TestClient(test_app) as test_client:
        blob = next_random_bytes(rng)
        r = test_client.put(
            "/local",
            auth=BearerAuth(issue_client_access_token(analysis_client_id)),
            files=wrap_bytes_for_request(blob),
        )

        assert r.status_code == status.HTTP_200_OK

        model = LocalUploadResponse(**r.json())

        time.sleep(1)

        with postgres.atomic():
            # Check database for existence.
            assert crud.Result.select().where(crud.Result.object_id == model.object_id).exists()

        # Check if file exists in S3.
        s3.stat_object(s3_bucket, f"local/{project_id}/{model.object_id}")
