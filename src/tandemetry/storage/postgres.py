from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from importlib.resources import files

from alembic import command
from alembic.config import Config
from sqlalchemy import URL, Connection, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from tandemetry.settings import PostgresSettings

MIGRATIONS = files("tandemetry.storage") / "postgres_migrations"
HEAD = "head"
REVISION_ID_DIGITS = 4
CURRENT_REVISION = text("SELECT version_num FROM alembic_version")
MIGRATION_LOCK = text("SELECT pg_advisory_xact_lock(hashtext('tandemetry.migrations'))")
LOCK_TIMEOUT = text("SELECT set_config('lock_timeout', :timeout, true)")
MILLISECONDS_PER_SECOND = 1000


def postgres_url(settings: PostgresSettings) -> URL:
    """The asyncpg connection URL of the configured database."""
    return URL.create(
        "postgresql+asyncpg",
        username=settings.username,
        password=settings.password.get_secret_value(),
        host=settings.host,
        port=settings.port,
        database=settings.database,
    )


@asynccontextmanager
async def postgres_engine(settings: PostgresSettings) -> AsyncIterator[AsyncEngine]:
    """An async engine on the configured database, disposed on exit."""
    engine = create_async_engine(postgres_url(settings), hide_parameters=True)
    try:
        yield engine
    finally:
        await engine.dispose()


@contextmanager
def failures_as(error_type: type[Exception]) -> Iterator[None]:
    """Re-raise a failed PostgreSQL call as `error_type`, keeping the first line of its message."""
    try:
        yield
    except (SQLAlchemyError, OSError) as error:
        raise error_type(str(error).splitlines()[0]) from error


async def require_connection(engine: AsyncEngine) -> None:
    """Connect once, so an unreachable database fails now rather than on first use."""
    async with engine.connect():
        pass


def is_numbered(revision: str | None) -> bool:
    """Whether a revision id is a four-digit number, as every revision in the chain is."""
    return revision is not None and len(revision) == REVISION_ID_DIGITS and revision.isdigit()


def next_revision_id(head: str | None) -> str:
    """The four-digit id that follows `head`, `0001` for the first revision."""
    return f"{int(head or 0) + 1:0{REVISION_ID_DIGITS}d}"


def guard_migration(connection: Connection, settings: PostgresSettings) -> None:
    """Hold the migration lock and bound waits for table locks until the transaction ends."""
    connection.execute(MIGRATION_LOCK)
    timeout = round(settings.migration_lock_timeout_s * MILLISECONDS_PER_SECOND)
    connection.execute(LOCK_TIMEOUT, {"timeout": f"{timeout}ms"})


def alembic_config(connection: Connection, settings: PostgresSettings) -> Config:
    """Alembic configuration that migrates over an open connection with the packaged scripts."""
    config = Config()
    config.set_main_option("script_location", str(MIGRATIONS))
    config.attributes["connection"] = connection
    config.attributes["settings"] = settings
    return config


def _upgrade(connection: Connection, settings: PostgresSettings) -> str | None:
    command.upgrade(alembic_config(connection, settings), HEAD)
    revision: str | None = connection.scalar(CURRENT_REVISION)
    return revision


class PostgresMigrator:
    """Brings the configuration database to the newest Alembic revision."""

    def __init__(self, engine: AsyncEngine, settings: PostgresSettings) -> None:
        self._engine = engine
        self._settings = settings

    async def apply(self) -> str | None:
        """Apply every pending migration; the revision the database is at afterwards."""
        async with self._engine.begin() as connection:
            return await connection.run_sync(_upgrade, self._settings)
