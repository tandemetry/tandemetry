import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from testcontainers.core.container import DockerContainer

from tandemetry.auth.api_keys import ApiKey, Authorship, Scope
from tandemetry.cli.streams import migrate_postgres
from tandemetry.settings import PostgresSettings
from tandemetry.storage.postgres import postgres_engine
from tandemetry.storage.postgres_api_keys import PostgresApiKeyStore
from tandemetry.storage.postgres_deliveries import PostgresDeliveryLedger
from tests.conftest import POSTGRES_WORKLOADS, as_workload, workload_password

pytestmark = pytest.mark.integration

NOW = datetime(2026, 12, 19, 12, 0, tzinfo=UTC)
DIGEST = bytes(32)
KEY = ApiKey("abcd1234", "ci", frozenset({Scope.METRICS_READ}), NOW, NOW + timedelta(days=30))
BY = Authorship("olena@example.com")
SCHEMA_CHANGES = (
    "CREATE TABLE scratch (id int)",
    "DROP TABLE api_keys",
    "ALTER TABLE api_keys ADD COLUMN scratch int",
    "TRUNCATE webhook_deliveries",
    "ALTER TABLE api_key_audit DISABLE TRIGGER api_key_audit_append_only",
    "DROP FUNCTION refuse_api_key_audit_change() CASCADE",
    "CREATE ROLE scratch",
    "CREATE TEMPORARY TABLE scratch (id int)",
    "SELECT version_num FROM migrations.alembic_version",
    "UPDATE migrations.alembic_version SET version_num = '9999'",
)


def apply_roles(container: DockerContainer, superuser: PostgresSettings, database: str) -> None:
    environment = {
        "PGHOST": "127.0.0.1",
        "PGUSER": superuser.username,
        "PGPASSWORD": superuser.password.get_secret_value(),
        "PGDATABASE": database,
    } | {
        f"POSTGRES_{workload.upper()}_PASSWORD": workload_password(workload)
        for workload in POSTGRES_WORKLOADS
    }
    exit_code, output = container.get_wrapped_container().exec_run(
        ["psql", "--no-psqlrc", "--file", "/roles/roles.sql"], environment=environment
    )
    assert exit_code == 0, output.decode()


async def serve_round_trip(settings: PostgresSettings) -> None:
    async with postgres_engine(settings) as engine:
        keys = PostgresApiKeyStore(engine)
        await keys.add(KEY, DIGEST, BY)
        await keys.record_use(KEY.id, NOW, timedelta(minutes=1))
        await keys.revoke(KEY.id, NOW, BY)
        users = {change.database_user for change in await keys.history()}
        assert users == {settings.username}
        ledger = PostgresDeliveryLedger(engine)
        assert await ledger.claim(DIGEST, NOW, NOW - timedelta(days=1))
        await ledger.release(DIGEST)
        await ledger.purge(NOW)


async def execute(settings: PostgresSettings, sql: str) -> None:
    async with postgres_engine(settings) as engine, engine.begin() as connection:
        await connection.execute(text(sql))


async def table_owners(settings: PostgresSettings) -> set[str]:
    async with postgres_engine(settings) as engine, engine.connect() as connection:
        result = await connection.execute(
            text("SELECT DISTINCT tableowner FROM pg_tables WHERE schemaname = 'public'")
        )
        return set(result.scalars())


@pytest.fixture
def roles(
    postgres_container: tuple[DockerContainer, PostgresSettings],
    postgres_settings: PostgresSettings,
) -> PostgresSettings:
    container, superuser = postgres_container
    apply_roles(container, superuser, postgres_settings.database)
    return postgres_settings


def test_migrate_owns_the_schema_and_serve_uses_its_tables(roles: PostgresSettings) -> None:
    assert asyncio.run(migrate_postgres(as_workload(roles, "migrate")))
    asyncio.run(serve_round_trip(as_workload(roles, "serve")))
    assert asyncio.run(table_owners(roles)) == {"tandemetry_migrate"}


@pytest.mark.parametrize("sql", SCHEMA_CHANGES)
def test_serve_cannot_change_the_schema(roles: PostgresSettings, sql: str) -> None:
    asyncio.run(migrate_postgres(as_workload(roles, "migrate")))
    with pytest.raises(DBAPIError, match=r"permission denied|must be owner"):
        asyncio.run(execute(as_workload(roles, "serve"), sql))


def test_the_roles_script_runs_again_without_harm(
    postgres_container: tuple[DockerContainer, PostgresSettings], roles: PostgresSettings
) -> None:
    container, superuser = postgres_container
    asyncio.run(migrate_postgres(as_workload(roles, "migrate")))
    apply_roles(container, superuser, roles.database)
    asyncio.run(serve_round_trip(as_workload(roles, "serve")))


def test_the_roles_script_takes_over_a_database_an_earlier_user_migrated(
    postgres_container: tuple[DockerContainer, PostgresSettings],
    postgres_settings: PostgresSettings,
) -> None:
    container, superuser = postgres_container
    revision = asyncio.run(migrate_postgres(postgres_settings))
    apply_roles(container, superuser, postgres_settings.database)
    assert asyncio.run(table_owners(postgres_settings)) == {"tandemetry_migrate"}
    assert asyncio.run(migrate_postgres(as_workload(postgres_settings, "migrate"))) == revision
    asyncio.run(serve_round_trip(as_workload(postgres_settings, "serve")))
