from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from importlib.resources import files

from alembic import command
from alembic.config import Config
from sqlalchemy import URL, Connection, text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from tandemetry.settings import PostgresSettings

MIGRATIONS = files("tandemetry.storage") / "postgres_migrations"
HEAD = "head"
CURRENT_REVISION = text("SELECT version_num FROM alembic_version")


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


def _upgrade(connection: Connection) -> str | None:
    config = Config()
    config.set_main_option("script_location", str(MIGRATIONS))
    config.attributes["connection"] = connection
    command.upgrade(config, HEAD)
    revision: str | None = connection.scalar(CURRENT_REVISION)
    return revision


class PostgresMigrator:
    """Brings the configuration database to the newest Alembic revision."""

    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def apply(self) -> str | None:
        """Apply every pending migration; the revision the database is at afterwards."""
        async with self._engine.begin() as connection:
            return await connection.run_sync(_upgrade)
