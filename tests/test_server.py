import uuid

from fastapi import FastAPI
from flame_hub import HubAPIError
import peewee as pw
import pytest
from starlette import status
from minio import S3Error

from project.dependencies import get_storage_client, get_postgres_db, get_local_s3
from project.server import load_pyproject, get_server_instance
from tests.common.auth import BearerAuth, issue_client_access_token
from tests.common.helpers import temporarily_change_dependency, next_uuid
from tests.common.rest import detail_of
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
