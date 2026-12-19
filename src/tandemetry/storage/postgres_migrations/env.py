import asyncio
from logging.config import fileConfig

from alembic import context
from alembic.operations.ops import MigrationScript
from alembic.runtime.migration import MigrationContext
from alembic.script import ScriptDirectory
from sqlalchemy import Connection

from tandemetry.settings import PostgresSettings, Settings
from tandemetry.storage.postgres import (
    VERSION_SCHEMA,
    guard_migration,
    is_numbered,
    next_revision_id,
    postgres_engine,
)
from tandemetry.storage.postgres_schema import METADATA


def numbered(
    migration: MigrationContext, revision: object, directives: list[MigrationScript]
) -> None:
    script = directives[0]
    options = context.config.cmd_opts
    if getattr(options, "autogenerate", False) and script.upgrade_ops_list[0].is_empty():
        directives.clear()
        return
    if not is_numbered(script.rev_id):
        head = ScriptDirectory.from_config(context.config).get_current_head()
        script.rev_id = next_revision_id(head)


def migrate(connection: Connection, settings: PostgresSettings) -> None:
    guard_migration(connection, settings)
    context.configure(
        connection=connection,
        target_metadata=METADATA,
        process_revision_directives=numbered,
        version_table_schema=VERSION_SCHEMA,
    )
    with context.begin_transaction():
        context.run_migrations()


async def migrate_configured_database(settings: PostgresSettings) -> None:
    async with postgres_engine(settings) as engine, engine.begin() as connection:
        await connection.run_sync(migrate, settings)


connection = context.config.attributes.get("connection")
if connection is not None:
    migrate(connection, context.config.attributes["settings"])
else:
    if context.config.config_file_name is not None:
        fileConfig(context.config.config_file_name, disable_existing_loggers=False)
    asyncio.run(migrate_configured_database(Settings().postgres))
