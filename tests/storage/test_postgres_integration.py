import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from alembic.autogenerate import compare_metadata
from alembic.runtime.migration import MigrationContext
from sqlalchemy import Connection, select

from tandemetry.auth.api_keys import (
    ApiKey,
    ApiKeys,
    IssuedKey,
    Revocation,
    Scope,
    presented_key,
    secret_digest,
)
from tandemetry.cli.streams import migrate_postgres
from tandemetry.settings import PostgresSettings
from tandemetry.storage.postgres import postgres_engine
from tandemetry.storage.postgres_api_keys import PostgresApiKeyStore
from tandemetry.storage.postgres_schema import API_KEYS, METADATA
from tests.fakes import AdvancingClock

pytestmark = pytest.mark.integration

NOW = datetime(2026, 12, 17, 9, 0, tzinfo=UTC)
READ = frozenset({Scope.METRICS_READ})


def test_migrating_twice_ends_at_the_same_revision(postgres_settings: PostgresSettings) -> None:
    revisions = [asyncio.run(migrate_postgres(postgres_settings)) for _ in range(2)]
    assert revisions == ["0001", "0001"]


def schema_drift(connection: Connection) -> list[object]:
    differences: list[object] = compare_metadata(MigrationContext.configure(connection), METADATA)
    return differences


async def drift_after_migrating(settings: PostgresSettings) -> list[object]:
    await migrate_postgres(settings)
    async with postgres_engine(settings) as engine, engine.connect() as connection:
        return await connection.run_sync(schema_drift)


def test_the_migrated_database_matches_the_query_schema(
    postgres_settings: PostgresSettings,
) -> None:
    assert asyncio.run(drift_after_migrating(postgres_settings)) == []


async def issue_two_revoke_the_first(
    settings: PostgresSettings,
) -> tuple[IssuedKey, list[ApiKey], list[Revocation], list[bytes]]:
    await migrate_postgres(settings)
    async with postgres_engine(settings) as engine:
        clock = AdvancingClock(NOW)
        keys = ApiKeys(PostgresApiKeyStore(engine), clock)
        first = await keys.issue("first", READ, timedelta(days=1))
        clock.now += timedelta(minutes=1)
        await keys.issue("second", READ, timedelta(days=2))
        outcomes = [await keys.revoke(key_id) for key_id in (first.key.id, first.key.id, "none")]
        async with engine.connect() as connection:
            digests = await connection.scalars(
                select(API_KEYS.c.secret_sha256).where(API_KEYS.c.id == first.key.id)
            )
            return first, list(await keys.all()), outcomes, list(digests)


def test_keys_round_trip_with_only_the_digest_stored(postgres_settings: PostgresSettings) -> None:
    first, stored, outcomes, digests = asyncio.run(issue_two_revoke_the_first(postgres_settings))
    presented = presented_key(first.plaintext)
    assert presented is not None
    assert [key.name for key in stored] == ["first", "second"]
    revoked_at = NOW + timedelta(minutes=1)
    assert stored[0] == ApiKey(
        first.key.id, "first", READ, NOW, NOW + timedelta(days=1), revoked_at
    )
    assert outcomes == [Revocation.REVOKED, Revocation.ALREADY_REVOKED, Revocation.UNKNOWN]
    assert digests == [secret_digest(presented.secret)]
