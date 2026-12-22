import logging
import re

from urllib3.response import HTTPResponse
import uuid
from typing import Annotated

import flame_hub
import peewee as pw
from playhouse.pool import PooledPostgresqlDatabase
from fastapi import Depends, UploadFile, APIRouter, HTTPException, File, Form, Query
from fastapi.concurrency import run_in_threadpool
from cryptography.hazmat.primitives.asymmetric import ec
from minio import Minio, S3Error
from pydantic import BaseModel, HttpUrl, Field
from starlette import status
from starlette.requests import Request
from starlette.responses import StreamingResponse
from psycopg2 import DatabaseError

from project import crud
from project.config import Settings
from project.dependencies import (
    get_analysis_id,
    get_settings,
    get_local_s3,
    get_postgres_db,
    get_core_client,
    get_storage_client,
    get_ecdh_private_key,
    get_node_id,
    get_project_id,
    client_is_hub_adapter,
)
from project.routers.intermediate import IntermediateUploadResponse, submit_intermediate_result_to_hub
from project.utils import db_session

router = APIRouter()
logger = logging.getLogger(__name__)

_TAG_PATTERN = re.compile(r"[a-z0-9]{1,2}|[a-z0-9][a-z0-9-]{,30}[a-z0-9]")


def is_valid_tag(tag: str) -> bool:
    return _TAG_PATTERN.fullmatch(tag) is not None


def create_result(
    object_id: uuid.UUID | str,
    analysis_id: str,
    project_id: str,
    db: pw.PostgresqlDatabase,
    filename: str | None = None,
):
    with db_session(db):
        crud.Result.create(
            client_id=analysis_id,  # the `client_id` column holds the analysis id
            object_id=object_id,
            project_id=project_id,
            filename=filename or str(object_id),
        )


def touch_result(object_id: uuid.UUID | str) -> crud.Result | None:
    result = crud.Result.get_or_none(object_id=object_id)
    # Result can be None for local files that exist in S3, but not in the database for legacy reasons.
    if result is not None:
        result.touch()

    return result


def tag_object(
    tag: str,
    db: pw.PostgresqlDatabase,
    project_id: uuid.UUID | str,
    object_id: uuid.UUID | str,
) -> crud.Result:
    if not is_valid_tag(tag):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=f"Invalid tag `{tag}`")

    with db_session(db):
        result, _ = crud.Result.get_or_create(object_id=object_id)  # get or create for legacy reasons
        tag, _ = crud.Tag.get_or_create(tag_name=tag, project_id=project_id)
        crud.TaggedResult.get_or_create(tag=tag, result=result)

        result.touch()

    return result


class LocalUploadResponse(BaseModel):
    url: HttpUrl
    object_id: uuid.UUID


class LocalTag(BaseModel):
    name: str
    url: HttpUrl


class LocalTagListResponse(BaseModel):
    tags: Annotated[list[LocalTag], Field(default_factory=list)]


class LocalTaggedResult(BaseModel):
    filename: str
    url: HttpUrl


class LocalTaggedResultListResponse(BaseModel):
    results: Annotated[list[LocalTaggedResult], Field(default_factory=list)]


class ProjectMetadata(BaseModel):
    total_size: Annotated[int, Field(ge=0)]
    files_count: Annotated[int, Field(ge=0)]


def _get_object_from_s3(
    s3: Minio, settings: Settings, project_id: str, object_id: uuid.UUID, analysis_id: str
) -> HTTPResponse:
    try:
        return s3.get_object(
            settings.s3.bucket,
            f"local/{project_id}/{object_id}",
        )
    except S3Error as e:
        if e.code in ("NoSuchKey", "NoSuchObject"):
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Object with ID {object_id} does not exist",
            )

        logger.exception(
            "Could not get object `%s` for analysis `%s` which is associated to project `%s`.",
            object_id,
            analysis_id,
            project_id,
        )

        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail="Unexpected error from object store",
        )


@router.put(
    "",
    response_model=LocalUploadResponse,
    summary="Upload file as intermediate result to local storage",
    operation_id="putLocalResult",
    name="local.put",
)
async def submit_intermediate_result_to_local(
    analysis_id: Annotated[str, Depends(get_analysis_id)],
    project_id: Annotated[str, Depends(get_project_id)],
    file: Annotated[UploadFile, File()],
    settings: Annotated[Settings, Depends(get_settings)],
    s3: Annotated[Minio, Depends(get_local_s3)],
    db: Annotated[PooledPostgresqlDatabase, Depends(get_postgres_db)],
    request: Request,
    tag: Annotated[str | None, Form()] = None,
):
    """Upload a file as a local result.
    Returns a 200 on success.
    This endpoint uploads the file and returns a link with which it can be retrieved.
    An optional tag can be supplied to group the file with other files."""
    object_id = uuid.uuid4()
    object_name = f"local/{project_id}/{object_id}"

    if tag is not None and not is_valid_tag(tag):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=f"Invalid tag `{tag}`")

    create_result(object_id=object_id, analysis_id=analysis_id, project_id=project_id, db=db, filename=file.filename)

    if tag is not None:
        tag_object(tag=tag, db=db, project_id=project_id, object_id=object_id)

    await run_in_threadpool(
        s3.put_object,
        bucket_name=settings.s3.bucket,
        object_name=object_name,
        data=file.file,
        length=file.size,
        content_type=file.content_type or "application/octet-stream",
    )

    return LocalUploadResponse(
        object_id=object_id,
        url=str(
            request.url_for(
                "local.object.get",
                object_id=object_id,
            )
        ),
    )


def _delete_project_from_s3(
    s3: Minio,
    settings: Settings,
    project_id: str,
) -> list[str]:
    object_ids = []
    for object_ in s3.list_objects(settings.s3.bucket, prefix=f"local/{project_id}/", recursive=True):
        s3.remove_object(settings.s3.bucket, object_.object_name)
        object_ids.append(object_.object_name.split("/")[-1])

    # Delete the project directory.
    s3.remove_object(settings.s3.bucket, f"local/{project_id}/")

    return object_ids


@router.delete(
    "",
    summary="Delete all local results and database entries related to the specified project.",
    operation_id="deleteLocalResults",
    name="local.delete",
    dependencies=[Depends(client_is_hub_adapter)],
)
async def delete_local_results(
    project_id: str,
    s3: Annotated[Minio, Depends(get_local_s3)],
    db: Annotated[PooledPostgresqlDatabase, Depends(get_postgres_db)],
    core_client: Annotated[flame_hub.CoreClient, Depends(get_core_client)],
    settings: Annotated[Settings, Depends(get_settings)],
):
    """Delete all objects in S3 and all Postgres result database entries related to the specified project. Returns a
    200 on success, a 400 if the project is still available on the Hub and a 403 if it is not the Hub Adapter client
    that sends the request. In both error cases nothing is deleted at all."""
    if core_client.get_project(project_id) is not None:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Project '{project_id}' will not be deleted because it is still available on the Hub.",
        )

    deleted_object_ids = await run_in_threadpool(
        _delete_project_from_s3,
        s3=s3,
        settings=settings,
        project_id=project_id,
    )

    with db_session(db):
        crud.Result.delete().where(crud.Result.object_id.in_(deleted_object_ids)).execute()
        crud.Tag.delete().where(crud.Tag.project_id == project_id).execute()


def _get_projects_metadata(
    project_ids: list[str],
    s3: Minio,
    settings: Settings,
) -> dict[str, ProjectMetadata]:
    metadata = {}

    for project_id in project_ids:
        total_size, count = 0, 0

        for obj in s3.list_objects(settings.s3.bucket, prefix=f"local/{project_id}/", recursive=True):
            total_size += obj.size
            count += 1

        metadata[project_id] = ProjectMetadata(total_size=total_size, files_count=count)

    return metadata


@router.get(
    "",
    summary="Get metadata for the specified project.",
    operation_id="getProjectMetadata",
    name="local.get",
    response_model=dict[str, ProjectMetadata],
    dependencies=[Depends(client_is_hub_adapter)],
)
async def get_project_metadata(
    s3: Annotated[Minio, Depends(get_local_s3)],
    settings: Annotated[Settings, Depends(get_settings)],
    project_ids: Annotated[list[str] | None, Query()] = None,
):
    """Returns metadata for the specified projects like the total size or count of all files related to that project."""
    if project_ids is None:
        project_ids = [
            obj.object_name.removeprefix("local/").rstrip("/")
            for obj in s3.list_objects(bucket_name=settings.s3.bucket, prefix="local/", recursive=False)
            if obj.is_dir
        ]

    return await run_in_threadpool(
        _get_projects_metadata,
        project_ids=project_ids,
        s3=s3,
        settings=settings,
    )


@router.get(
    "/tags",
    summary="Get tags for a specific project",
    operation_id="getProjectTags",
    response_model=LocalTagListResponse,
    name="local.tags.get",
)
async def get_project_tags(
    project_id: Annotated[str, Depends(get_project_id)],
    db: Annotated[PooledPostgresqlDatabase, Depends(get_postgres_db)],
    request: Request,
):
    """Get a list of tags assigned to the project for an analysis.
    Returns a 200 on success."""
    with db_session(db):
        db_tags = crud.Tag.select().where(crud.Tag.project_id == project_id)

    return LocalTagListResponse(
        tags=[
            LocalTag(
                name=tag.tag_name,
                url=str(
                    request.url_for(
                        "local.tags.name.get",
                        tag_name=tag.tag_name,
                    )
                ),
            )
            for tag in db_tags
        ]
    )


@router.post(
    "/tags",
    summary="Tag an existing object",
    operation_id="tagObject",
    response_model=LocalTaggedResult,
    name="local.tags.post",
)
async def create_object_tag(
    tag_name: str,
    object_id: uuid.UUID,
    analysis_id: Annotated[str, Depends(get_analysis_id)],
    project_id: Annotated[str, Depends(get_project_id)],
    settings: Annotated[Settings, Depends(get_settings)],
    db: Annotated[PooledPostgresqlDatabase, Depends(get_postgres_db)],
    s3: Annotated[Minio, Depends(get_local_s3)],
    request: Request,
):
    """Tag a specific object and return that file.
    Returns a 200 on success."""
    # Check if an object with that ID exists and properly release the connection afterward.
    s3_response = await run_in_threadpool(
        _get_object_from_s3,
        s3=s3,
        settings=settings,
        project_id=project_id,
        object_id=object_id,
        analysis_id=analysis_id,
    )
    s3_response.close()
    s3_response.release_conn()

    result = tag_object(tag_name, db, project_id, object_id)

    return LocalTaggedResult(
        filename=result.filename,
        url=str(request.url_for("local.object.get", object_id=object_id)),
    )


@router.get(
    "/tags/{tag_name}",
    summary="Get results linked to a specific tag",
    operation_id="getTaggedResults",
    response_model=LocalTaggedResultListResponse,
    name="local.tags.name.get",
)
async def get_results_by_project_tag(
    tag_name: str,
    project_id: Annotated[str, Depends(get_project_id)],
    db: Annotated[PooledPostgresqlDatabase, Depends(get_postgres_db)],
    request: Request,
):
    """Get a list of files assigned to a tag.
    Returns a 200 on success."""
    with db_session(db):
        db_tagged_results = (
            crud.Result.select()
            .join(crud.TaggedResult)
            .join(crud.Tag)
            .where((crud.Tag.project_id == project_id) & (crud.Tag.tag_name == tag_name))
        )

        for result in db_tagged_results:
            result.touch()

    return LocalTaggedResultListResponse(
        results=[
            LocalTaggedResult(
                filename=result.filename,
                url=str(
                    request.url_for(
                        "local.object.get",
                        object_id=result.object_id,
                    )
                ),
            )
            for result in db_tagged_results
        ],
    )


@router.get(
    "/{object_id}",
    summary="Get intermediate result as file from local storage",
    operation_id="getLocalResult",
    name="local.object.get",
)
async def retrieve_intermediate_result_from_local(
    analysis_id: Annotated[str, Depends(get_analysis_id)],
    project_id: Annotated[str, Depends(get_project_id)],
    object_id: uuid.UUID,
    settings: Annotated[Settings, Depends(get_settings)],
    s3: Annotated[Minio, Depends(get_local_s3)],
    db: Annotated[PooledPostgresqlDatabase, Depends(get_postgres_db)],
):
    """Get a local result as file."""
    s3_response = await run_in_threadpool(
        _get_object_from_s3,
        s3=s3,
        settings=settings,
        project_id=project_id,
        object_id=object_id,
        analysis_id=analysis_id,
    )

    try:
        with db_session(db):
            touch_result(object_id)
    except (pw.PeeweeException, DatabaseError) as e:
        s3_response.close()
        s3_response.release_conn()
        raise e

    # Manually iterate the response here to properly close the response because StreamingResponse does not do it
    # automatically.
    async def _iter_response(response):
        try:
            while chunk := await run_in_threadpool(response.read, amt=1_024 * 1_024):
                yield chunk
        finally:
            response.close()
            response.release_conn()

    return StreamingResponse(
        _iter_response(s3_response),
        media_type=s3_response.headers.get("Content-Type", "application/octet-stream"),
    )


@router.delete(
    "/{object_id}",
    summary="Delete a file from local storage.",
    operation_id="deleteLocalFile",
    name="local.object.delete",
)
async def delete_local_result(
    object_id: uuid.UUID,
    analysis_id: Annotated[str, Depends(get_analysis_id)],
    project_id: Annotated[str, Depends(get_project_id)],
    settings: Annotated[Settings, Depends(get_settings)],
    s3: Annotated[Minio, Depends(get_local_s3)],
    db: Annotated[PooledPostgresqlDatabase, Depends(get_postgres_db)],
):
    """Delete a file from the local storage. This means that the file itself is deleted from the S3 and all database
    entries related to that file are deleted as well."""
    try:
        s3.stat_object(settings.s3.bucket, f"local/{project_id}/{object_id}")  # Check if the object exists.
    except S3Error as e:
        if e.code in ("NoSuchKey", "NoSuchObject"):
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Object with ID {object_id} does not exist",
            )
        else:
            logger.exception(
                "Could not get object `%s` for analysis `%s` which is associated to project `%s`.",
                object_id,
                analysis_id,
                project_id,
            )
            raise HTTPException(
                status_code=status.HTTP_502_BAD_GATEWAY,
                detail="Unexpected error from object store",
            )
    else:
        s3.remove_object(settings.s3.bucket, f"local/{project_id}/{object_id}")

    with db_session(db):
        crud.Result.delete().where(crud.Result.object_id == object_id).execute()


@router.put(
    "/upload",
    summary="Upload a local file directly to the Hub",
    operation_id="uploadLocalFile",
    response_model=IntermediateUploadResponse,
    name="local.upload.put",
)
async def upload_local_file(
    object_id: uuid.UUID,
    request: Request,
    remote_node_id: str,
    analysis_id: Annotated[str, Depends(get_analysis_id)],
    project_id: Annotated[str, Depends(get_project_id)],
    s3: Annotated[Minio, Depends(get_local_s3)],
    settings: Annotated[Settings, Depends(get_settings)],
    core_client: Annotated[flame_hub.CoreClient, Depends(get_core_client)],
    storage_client: Annotated[flame_hub.StorageClient, Depends(get_storage_client)],
    db: Annotated[PooledPostgresqlDatabase, Depends(get_postgres_db)],
    private_key: Annotated[ec.EllipticCurvePrivateKey, Depends(get_ecdh_private_key)],
    node_id: Annotated[uuid.UUID, Depends(get_node_id)],
):
    """Upload a local file directly to the FLAME Hub so that the requesting service does not have to load the file in
    its working memory to use the intermediate upload endpoint. Returns a 200 on success. This endpoint returns a link
    with which it can be retrieved."""
    with db_session(db):
        result = touch_result(object_id)

    s3_response = await run_in_threadpool(
        _get_object_from_s3,
        s3=s3,
        settings=settings,
        project_id=project_id,
        object_id=object_id,
        analysis_id=analysis_id,
    )

    try:
        file = UploadFile(
            file=s3_response,
            filename=result.filename if result is not None else str(object_id),  # legacy condition
            headers=s3_response.headers,
        )

        return await submit_intermediate_result_to_hub(
            file=file,
            request=request,
            analysis_id=analysis_id,
            core_client=core_client,
            storage_client=storage_client,
            private_key=private_key,
            remote_node_id=remote_node_id,
            node_id=node_id,
        )
    finally:
        s3_response.close()
        s3_response.release_conn()
