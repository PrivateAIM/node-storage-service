import asyncio
import logging.config
from contextlib import asynccontextmanager, ExitStack, suppress
import ssl
import uuid
import time
from typing import Annotated
from datetime import timedelta

from cryptography.hazmat.primitives.asymmetric import ec
from flame_hub import CoreClient, StorageClient, HubAPIError
from flame_hub.auth import ClientAuth
from fastapi import FastAPI, Request, HTTPException, Depends
import httpx2 as httpx
from minio import Minio, S3Error
import peewee as pw
from psycopg2 import DatabaseError
from playhouse.pool import PooledPostgresqlDatabase
from starlette import status
import truststore
from opendp.mod import enable_features

from project import crypto, crud
from project.config import CryptoProvider, Settings
from project.crud import proxy as db_proxy, Result
from project.jwks import JWKSCache
from project.models import AppState
from project.routers import final, intermediate, local
from project.version import __version__
from project.utils import load_pyproject, load_readme
from project.dependencies import get_start_time
from project.utils import utc_now


_CLEANUP_LOCK_ID = 1337


_app: FastAPI | None = None
logger = logging.getLogger(__name__)


def init_db(db: PooledPostgresqlDatabase | pw.PostgresqlDatabase) -> None:
    db_proxy.initialize(db)
    with db_proxy:  # This tests the database connection.
        pass


def _build_ssl_context(s: Settings) -> ssl.SSLContext:
    # See https://www.python-httpx.org/advanced/ssl/#configuring-client-instances.
    ctx = truststore.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    if s.extra_ca_certs is not None:
        ctx.load_verify_locations(cafile=s.extra_ca_certs)
    return ctx


def _build_proxy_mounts(
    s: Settings,
    ssl_context: ssl.SSLContext,
    transport_cls: type[httpx.HTTPTransport] | type[httpx.AsyncHTTPTransport] = httpx.HTTPTransport,
) -> dict[str, httpx.HTTPTransport | httpx.AsyncHTTPTransport] | None:
    proxy_mounts = {}
    http_proxy_set = s.proxy.http_url is not None
    https_proxy_set = s.proxy.https_url is not None

    if http_proxy_set and https_proxy_set:
        proxy_mounts["http://"] = transport_cls(proxy=str(s.proxy.http_url))
        proxy_mounts["https://"] = transport_cls(proxy=str(s.proxy.https_url), verify=ssl_context)
    elif http_proxy_set or https_proxy_set:
        proxy_url = str(s.proxy.http_url) if http_proxy_set else str(s.proxy.https_url)
        proxy_mounts["http://"] = transport_cls(proxy=proxy_url)
        proxy_mounts["https://"] = transport_cls(proxy=proxy_url, verify=ssl_context)

    return proxy_mounts or None


def _build_jwks_cache(s: Settings, ssl_context: ssl.SSLContext) -> JWKSCache:
    def client_factory() -> httpx.AsyncClient:
        return httpx.AsyncClient(
            verify=ssl_context,
            mounts=_build_proxy_mounts(s, ssl_context, httpx.AsyncHTTPTransport),
        )

    return JWKSCache(jwks_url=str(s.oidc.certs_url), client_factory=client_factory)


def _get_ecdh_private_key(s: Settings) -> ec.EllipticCurvePrivateKey:
    # Settings enforce that either path or bytes are set.
    if s.crypto.provider == CryptoProvider.raw:
        return crypto.load_ecdh_private_key(s.crypto.ecdh_private_key.get_secret_value())

    if s.crypto.provider == CryptoProvider.file:
        return crypto.load_ecdh_private_key_from_path(s.crypto.ecdh_private_key_path)

    raise NotImplementedError(f"Unknown crypto provider {s.crypto.provider}.")


def _get_node_id(s: Settings, core_client: CoreClient) -> uuid.UUID:
    client_id = s.hub.auth.id
    nodes = core_client.find_nodes(filter={"clientId": client_id})

    if len(nodes) != 1:
        raise RuntimeError(f"Found {len(nodes)} nodes with the client id {client_id}.")

    return nodes[0].id


def cleanup_job(minio: Minio, postgres: PooledPostgresqlDatabase, ttl: timedelta, bucket: str) -> None:
    with postgres.connection_context():
        acquired = postgres.execute_sql("SELECT pg_try_advisory_lock(%s)", (_CLEANUP_LOCK_ID,)).fetchone()[0]

        if not acquired:
            logger.debug("Cleanup already running in another worker, skipping...")
            return

        try:
            logger.debug("Running cleanup...")
            cutoff = utc_now() - ttl

            results_to_delete = list(
                crud.Result.select(crud.Result.object_id, crud.Result.project_id).where(
                    crud.Result.last_accessed < cutoff
                )
            )

            successful, not_successful = [], []
            for result in results_to_delete:
                try:
                    minio.remove_object(bucket_name=bucket, object_name=f"local/{result.project_id}/{result.object_id}")
                except S3Error:
                    not_successful.append(result.object_id)
                    logger.exception("Failed to remove local file %s", result.object_id)
                else:
                    successful.append(result.object_id)

            crud.Result.delete().where(crud.Result.object_id.in_(successful)).execute()

            logger.debug(
                "Tried to delete %s local files: %s successful, %s not successful",
                len(results_to_delete),
                len(successful),
                len(not_successful),
            )
        finally:
            postgres.execute_sql("SELECT pg_advisory_unlock(%s)", (_CLEANUP_LOCK_ID,))


async def cleanup_loop(interval: int, *args, **kwargs) -> None:
    while True:
        await asyncio.sleep(interval)
        try:
            await asyncio.to_thread(cleanup_job, *args, **kwargs)
        except Exception:
            logger.exception("Cleanup failed")


@asynccontextmanager
async def lifespan(app: FastAPI):
    stack = ExitStack()
    cleanup_task = None

    try:
        s = Settings()
        logger.info("Successfully read and validated the configuration.")

        ssl_context = _build_ssl_context(s)
        # Generate new proxy mounts every time so that clients get fresh httpx2.HTTPTransport instances.
        auth_flow_client = httpx.Client(
            base_url=str(s.hub.auth_base_url),
            verify=ssl_context,
            mounts=_build_proxy_mounts(s, ssl_context),
            timeout=20,
        )
        stack.callback(auth_flow_client.close)

        auth = ClientAuth(s.hub.auth.id, s.hub.auth.secret.get_secret_value(), client=auth_flow_client)

        core_client = CoreClient(
            client=httpx.Client(
                base_url=str(s.hub.core_base_url),
                auth=auth,
                verify=ssl_context,
                mounts=_build_proxy_mounts(s, ssl_context),
                timeout=20,  # TODO: better solution for hardcoding the timeout here
            )
        )
        stack.callback(core_client.close)

        storage_client = StorageClient(
            client=httpx.Client(
                base_url=str(s.hub.storage_base_url),
                auth=auth,
                verify=ssl_context,
                mounts=_build_proxy_mounts(s, ssl_context),
                timeout=httpx.Timeout(
                    20, read=None, write=None
                ),  # TODO: better solution for hardcoding the timeout here
            )
        )
        stack.callback(storage_client.close)

        logger.info("Successfully instantiated the core and storage client to communicate with the Hub.")

        minio = Minio(
            s.s3.endpoint,
            access_key=s.s3.access_key,
            secret_key=s.s3.secret_key.get_secret_value(),
            region=s.s3.region,
            secure=s.s3.use_ssl,
        )
        if not minio.bucket_exists(bucket_name=s.s3.bucket):
            raise RuntimeError(f"Bucket '{s.s3.bucket}' does not exist.")
        logger.info("Connected to S3 object storage under %s.", s.s3.endpoint)

        postgres = PooledPostgresqlDatabase(
            s.postgres.db,
            user=s.postgres.user,
            password=s.postgres.password.get_secret_value(),
            host=s.postgres.host,
            port=s.postgres.port,
            max_connections=s.postgres.max_connections,
            stale_timeout=s.postgres.stale_timeout,
            keepalives=1,
            keepalives_idle=s.postgres.keepalives_idle,
            keepalives_interval=s.postgres.keepalives_interval,
            keepalives_count=s.postgres.keepalives_count,
        )
        stack.callback(postgres.close_all)

        # Set the timedelta here so it can be used by Result.touch().
        Result.stale_threshold = timedelta(hours=s.postgres.stale_threshold)

        init_db(postgres)
        logger.info("Connected to database at port %s to store tags and results.", s.postgres.port)

        app.state.app_state = AppState(
            settings=s,
            core_client=core_client,
            storage_client=storage_client,
            ecdh_private_key=_get_ecdh_private_key(s),
            node_id=_get_node_id(s, core_client),
            s3_client=minio,
            postgres=postgres,
            start_time=time.monotonic(),
            jwks_cache=_build_jwks_cache(s, ssl_context),
        )
        logger.info("Building app state done.")

        # Enable OpenDP features.
        enable_features("contrib", "idealized-numerics")
        logger.info("Enabled OpenDP's 'idealized-numerics' and 'contrib' features.")

        # Start the cleanup loop.
        interval = s.cleanup_interval * 3_600  # Cleanup interval in seconds.
        cleanup_task = asyncio.create_task(
            cleanup_loop(
                interval=interval,
                minio=minio,
                postgres=postgres,
                ttl=timedelta(days=s.s3.TTL),
                bucket=s.s3.bucket,
            )
        )

        yield
    finally:
        # Cancel the cleanup task.
        if cleanup_task is not None:
            cleanup_task.cancel()
            with suppress(asyncio.CancelledError):
                await cleanup_task

        # Close all clients that were already registered.
        stack.close()
        logger.info("Successfully closed all database and client connections.")


def get_server_instance():
    global _app

    if _app is not None:
        return _app

    project_data = load_pyproject()
    project_readme = load_readme()

    logger = logging.getLogger(__name__)

    _app = FastAPI(
        title="FLAME Node Storage Service",
        summary=project_data.project.description,
        version=project_data.project.version,
        lifespan=lifespan,
        description=project_readme,
        license_info={
            "name": project_data.project.license,
            "identifier": project_data.project.license,
        },
        contact={
            "name": ", ".join([author.name for author in project_data.project.authors]),
            "url": "https://docs.privateaim.net/about/team.html",
        },
        servers=[
            {"url": "http://localhost:8000", "description": "Local"},
        ],
        openapi_tags=[
            {
                "name": "final",
                "description": "Upload final results to FLAME Hub",
            },
            {
                "name": "intermediate",
                "description": "Upload intermediate results to FLAME Hub",
            },
            {
                "name": "local",
                "description": "Upload intermediate results to local storage",
            },
            {
                "name": "healthz",
                "description": "Check whether the service is ready to process requests",
            },
            {
                "name": "info",
                "description": "General info about this service",
            },
        ],
    )

    @_app.get("/", operation_id="getInfo", tags=["info"], description="Get general info about this service")
    async def info(start_time: Annotated[float, Depends(get_start_time)]):
        return {
            "version": __version__,
            "uptime": int(time.monotonic() - start_time),
        }

    @_app.get("/healthz", operation_id="getHealth", tags=["healthz"], description="Check service readiness")
    async def do_healthcheck():
        """Check whether the service is ready to process requests. Responds with a 200 on success."""
        return {"status": "ok"}

    @_app.exception_handler(HubAPIError)
    async def handle_hub_api_error(_: Request, exc: HubAPIError):
        """Generic handler for Hub API errors."""
        remote_status_code = "unknown"
        if exc.error_response is not None:
            remote_status_code = exc.error_response.status_code

        error_msg = f"Unexpected response from Hub (status code {remote_status_code}): '{exc}'."
        logger.exception(error_msg)
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=error_msg,
        )

    @_app.exception_handler(pw.PeeweeException)
    @_app.exception_handler(DatabaseError)
    async def handle_database_error(_: Request, exc: pw.PeeweeException | DatabaseError):
        """Generic handler for database errors."""
        logger.exception("Unexpected database error: '%s'.", exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Unexpected database error.",
        )

    @_app.exception_handler(S3Error)
    async def handle_s3_error(_: Request, exc: S3Error):
        """Generic handler for S3 errors."""
        logger.exception("Unexpected S3 error: '%s'.", exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Unexpected S3 error.",
        )

    _app.include_router(
        final.router,
        prefix="/final",
        tags=["final"],
    )

    _app.include_router(
        intermediate.router,
        prefix="/intermediate",
        tags=["intermediate"],
    )

    _app.include_router(
        local.router,
        prefix="/local",
        tags=["local"],
    )

    return _app
