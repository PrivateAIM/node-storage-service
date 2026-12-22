from datetime import timedelta
import pytest
from fastapi import status
import string

from project.crud import Result
from project.routers.local import LocalUploadResponse
from tests.common.auth import BearerAuth, issue_client_access_token
from tests.common.helpers import next_random_bytes, eventually, next_random_string
from tests.common.rest import wrap_bytes_for_request


pytestmark = pytest.mark.live


def _get_local_file_last_access(postgres, object_id):
    with postgres.atomic():
        result = Result.get(object_id=object_id)
    return result.last_accessed


@pytest.fixture()
def random_tag():
    return next_random_string(charset=string.ascii_lowercase)


@pytest.fixture()
def local_file(test_client, rng, analysis_client_id, random_tag):
    blob = next_random_bytes(rng)

    r = test_client.put(
        "/local",
        auth=BearerAuth(issue_client_access_token(analysis_client_id)),
        files=wrap_bytes_for_request(blob),
        data={"tag": random_tag},
    )

    assert r.status_code == status.HTTP_200_OK

    model = LocalUploadResponse(**r.json())

    return model


@pytest.fixture()
def monkeypatch_stale_threshold(monkeypatch):
    monkeypatch.setattr(Result, "stale_threshold", timedelta(seconds=1))


@pytest.fixture()
def last_accessed(postgres, local_file):
    return _get_local_file_last_access(postgres, local_file.object_id)


def test_update_last_access_on_get(
    test_client,
    monkeypatch_stale_threshold,
    local_file,
    last_accessed,
    analysis_client_id,
    postgres,
):
    def _check():
        r = test_client.get(
            str(local_file.url),
            auth=BearerAuth(issue_client_access_token(analysis_client_id)),
        )

        status_ok = r.status_code == status.HTTP_200_OK
        file_touched = last_accessed < _get_local_file_last_access(postgres, local_file.object_id)

        return status_ok and file_touched

    assert eventually(_check)


def test_update_last_access_on_getting_project_tags(
    test_client,
    random_tag,
    local_file,
    last_accessed,
    analysis_client_id,
    postgres,
    monkeypatch_stale_threshold,
):
    def _check():
        r = test_client.get(
            f"/local/tags/{random_tag}",
            auth=BearerAuth(issue_client_access_token(analysis_client_id)),
        )

        status_ok = r.status_code == status.HTTP_200_OK
        file_touched = last_accessed < _get_local_file_last_access(postgres, local_file.object_id)

        return status_ok and file_touched

    assert eventually(_check)


def test_update_last_access_on_object_tag(
    test_client,
    local_file,
    last_accessed,
    analysis_client_id,
    postgres,
    monkeypatch_stale_threshold,
):
    def _check():
        r = test_client.post(
            "/local/tags",
            auth=BearerAuth(issue_client_access_token(analysis_client_id)),
            params={"tag_name": next_random_string(charset=string.ascii_lowercase), "object_id": local_file.object_id},
        )

        status_ok = r.status_code == status.HTTP_200_OK
        file_touched = last_accessed < _get_local_file_last_access(postgres, local_file.object_id)

        return status_ok and file_touched

    assert eventually(_check)
