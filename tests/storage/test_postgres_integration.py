import asyncio
import configparser
import os
import shutil
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from alembic import command
from alembic.autogenerate import compare_metadata
from alembic.runtime.migration import MigrationContext
from sqlalchemy import Connection, inspect, select, text
from sqlalchemy.exc import DBAPIError

from tandemetry.auth.api_keys import (
    ApiKey,
    ApiKeys,
    Authorship,
    IssuedKey,
    KeyAction,
    KeyChange,
    KeyStoreUnavailableError,
    Revocation,
    Scope,
    StoredKey,
    presented_key,
    secret_digest,
)
from tandemetry.cli.streams import migrate_postgres
from tandemetry.ingest.github.ports import DeliveryLedgerUnavailableError
from tandemetry.settings import PostgresSettings
from tandemetry.storage.postgres import (
    MIGRATION_LOCK,
    MIGRATIONS,
    alembic_config,
    postgres_engine,
)
from tandemetry.storage.postgres_api_keys import PostgresApiKeyStore
from tandemetry.storage.postgres_deliveries import PostgresDeliveryLedger
from tandemetry.storage.postgres_schema import API_KEYS, METADATA, WEBHOOK_DELIVERIES
from tests.fakes import AdvancingClock

pytestmark = pytest.mark.integration

NOW = datetime(2026, 12, 17, 9, 0, tzinfo=UTC)
READ = frozenset({Scope.METRICS_READ})
ALEMBIC_INI = Path(__file__).parents[2] / "alembic.ini"
MIGRATIONS_DIRECTORY = Path(str(MIGRATIONS))
HELD_SECONDS = 1.0
MAX_TIMEOUT_SECONDS = 15
HEAD = "0003"
BY = Authorship("olena@example.com", "SEC-7")
DIGEST = b"d" * 32
WINDOW = timedelta(hours=24)
ADD_COLUMN = """import sqlalchemy as sa
from alembic import op

revision = "0004"
down_revision = "0003"


def upgrade() -> None:
    op.add_column("api_keys", sa.Column("note", sa.String(20)))


def downgrade() -> None:
    op.drop_column("api_keys", "note")
"""


def test_migrating_twice_ends_at_the_same_revision(postgres_settings: PostgresSettings) -> None:
    revisions = [asyncio.run(migrate_postgres(postgres_settings)) for _ in range(2)]
    assert revisions == [HEAD, HEAD]


def upgrade_downgrade_upgrade(connection: Connection) -> list[set[str]]:
    config = alembic_config(connection, PostgresSettings())
    tables: list[set[str]] = []
    for step, target in (
        (command.upgrade, "head"),
        (command.downgrade, "base"),
        (command.upgrade, "head"),
    ):
        step(config, target)
        tables.append(set(inspect(connection).get_table_names()))
    return tables


async def round_trip(settings: PostgresSettings) -> list[set[str]]:
    async with postgres_engine(settings) as engine, engine.begin() as connection:
        return await connection.run_sync(upgrade_downgrade_upgrade)


def test_every_revision_downgrades_and_upgrades_again(postgres_settings: PostgresSettings) -> None:
    assert asyncio.run(round_trip(postgres_settings)) == [
        set(METADATA.tables),
        set(),
        set(METADATA.tables),
    ]


def alembic_run(
    settings: PostgresSettings, *arguments: str, config: Path = ALEMBIC_INI
) -> subprocess.CompletedProcess[str]:
    environment = {
        **os.environ,
        "TANDEMETRY_POSTGRES__HOST": settings.host,
        "TANDEMETRY_POSTGRES__PORT": str(settings.port),
        "TANDEMETRY_POSTGRES__USERNAME": settings.username,
        "TANDEMETRY_POSTGRES__PASSWORD": settings.password.get_secret_value(),
        "TANDEMETRY_POSTGRES__DATABASE": settings.database,
        "TANDEMETRY_POSTGRES__MIGRATION_LOCK_TIMEOUT_S": str(settings.migration_lock_timeout_s),
    }
    return subprocess.run(
        [sys.executable, "-m", "alembic", "-c", str(config), *arguments],
        capture_output=True,
        text=True,
        env=environment,
        cwd=ALEMBIC_INI.parent,
        timeout=MAX_TIMEOUT_SECONDS,
    )


def alembic(settings: PostgresSettings, *arguments: str, config: Path = ALEMBIC_INI) -> str:
    finished = alembic_run(settings, *arguments, config=config)
    assert finished.returncode == 0, finished.stderr
    return finished.stdout


def test_the_alembic_cli_reads_the_tandemetry_settings(postgres_settings: PostgresSettings) -> None:
    alembic(postgres_settings, "upgrade", "head")
    assert alembic(postgres_settings, "current").strip() == f"{HEAD} (head)"


def scratch_alembic(tmp_path: Path) -> Path:
    scripts = tmp_path / "migrations"
    shutil.copytree(MIGRATIONS_DIRECTORY, scripts, ignore=shutil.ignore_patterns("__pycache__"))
    parser = configparser.ConfigParser(interpolation=None)
    parser.read(ALEMBIC_INI)
    parser["alembic"]["script_location"] = str(scripts)
    ini = tmp_path / "alembic.ini"
    with ini.open("w") as written:
        parser.write(written)
    return ini


def generated_and_linted(ini: Path, settings: PostgresSettings, *arguments: str) -> str:
    versions = ini.parent / "migrations" / "versions"
    existing = set(versions.glob("*.py"))
    alembic(settings, "revision", *arguments, config=ini)
    (created,) = set(versions.glob("*.py")) - existing
    for linter in (["ruff", "check", "--no-cache"], ["mypy", "--strict"]):
        checked = subprocess.run(
            [sys.executable, "-m", *linter, str(created)],
            capture_output=True,
            text=True,
            cwd=ALEMBIC_INI.parent,
        )
        assert checked.returncode == 0, checked.stdout
    return created.read_text()


def test_a_new_revision_gets_the_next_number_and_passes_lint(
    postgres_settings: PostgresSettings, tmp_path: Path
) -> None:
    text = generated_and_linted(scratch_alembic(tmp_path), postgres_settings, "-m", "Add ids")
    assert 'revision = "0004"' in text
    assert 'down_revision = "0003"' in text
    assert "#" not in text


def test_a_numbered_rev_id_is_kept(postgres_settings: PostgresSettings, tmp_path: Path) -> None:
    text = generated_and_linted(
        scratch_alembic(tmp_path), postgres_settings, "--rev-id", "0007", "-m", "Later"
    )
    assert 'revision = "0007"' in text


def test_autogenerate_writes_the_schema_as_a_linted_first_revision(
    postgres_settings: PostgresSettings, tmp_path: Path
) -> None:
    ini = scratch_alembic(tmp_path)
    for revision in (tmp_path / "migrations" / "versions").glob("*.py"):
        revision.unlink()
    text = generated_and_linted(ini, postgres_settings, "--autogenerate", "-m", "Schema")
    assert 'revision = "0001"' in text
    assert "down_revision = None" in text
    for table in ("api_key_audit", "api_keys", "webhook_deliveries"):
        assert f'op.create_table(\n        "{table}",' in text
        assert f'op.drop_table("{table}")' in text
    assert "#" not in text


def test_autogenerate_on_a_migrated_database_writes_nothing(
    postgres_settings: PostgresSettings, tmp_path: Path
) -> None:
    ini = scratch_alembic(tmp_path)
    versions = tmp_path / "migrations" / "versions"
    shipped = set(versions.glob("*.py"))
    alembic(postgres_settings, "upgrade", "head", config=ini)
    alembic(postgres_settings, "revision", "--autogenerate", "-m", "nothing", config=ini)
    assert set(versions.glob("*.py")) == shipped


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
        first = await keys.issue("first", READ, timedelta(days=1), BY)
        clock.now += timedelta(minutes=1)
        await keys.issue("second", READ, timedelta(days=2), BY)
        outcomes = [
            await keys.revoke(key_id, BY) for key_id in (first.key.id, first.key.id, "none")
        ]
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


async def changes_of_one_key(
    settings: PostgresSettings,
) -> tuple[ApiKey, list[KeyChange]]:
    await migrate_postgres(settings)
    async with postgres_engine(settings) as engine:
        keys = ApiKeys(PostgresApiKeyStore(engine), lambda: NOW)
        key = (await keys.issue("ci", READ, timedelta(days=1), BY)).key
        for key_id in (key.id, key.id, "unknown1"):
            await keys.revoke(key_id, Authorship("taras"))
        return key, list(await keys.history())


def test_every_change_and_failed_revocation_is_recorded_with_its_author(
    postgres_settings: PostgresSettings,
) -> None:
    key, changes = asyncio.run(changes_of_one_key(postgres_settings))
    user = postgres_settings.username
    described = (key.id, "ci", READ, key.expires_at)
    revoke, taras = KeyAction.REVOKE, Authorship("taras")
    assert changes == [
        KeyChange(NOW, KeyAction.CREATE, "created", *described, BY, user),
        KeyChange(NOW, revoke, "revoked", *described, taras, user),
        KeyChange(NOW, revoke, "already revoked", *described, taras, user),
        KeyChange(NOW, revoke, "unknown", "unknown1", None, frozenset(), None, taras, user),
    ]


async def revoke_with_an_unknown_scope(settings: PostgresSettings) -> list[KeyChange]:
    await migrate_postgres(settings)
    async with postgres_engine(settings) as engine:
        keys = ApiKeys(PostgresApiKeyStore(engine), lambda: NOW)
        key = (await keys.issue("ci", READ, timedelta(days=1), BY)).key
        async with engine.begin() as connection:
            await connection.execute(text("UPDATE api_keys SET scopes = '{events:read}'"))
        assert await keys.revoke(key.id, BY) is Revocation.REVOKED
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO api_key_audit (at, action, outcome, key_id, scopes, actor) "
                    "VALUES (now(), 'rotate', 'rotated', 'abcd1234', '{}', 'x')"
                )
            )
        return list(await keys.history())


def test_scopes_and_actions_of_a_newer_version_stop_neither_revocation_nor_history(
    postgres_settings: PostgresSettings,
) -> None:
    changes = asyncio.run(revoke_with_an_unknown_scope(postgres_settings))
    assert [(change.action, change.scopes) for change in changes] == [
        ("create", READ),
        ("revoke", {"events:read"}),
        ("rotate", frozenset()),
    ]


async def change_with_a_refused_record(settings: PostgresSettings, action: KeyAction) -> ApiKey:
    await migrate_postgres(settings)
    refused = Authorship("x" * 201)
    async with postgres_engine(settings) as engine:
        keys = ApiKeys(PostgresApiKeyStore(engine), lambda: NOW)
        key = (await keys.issue("kept", READ, timedelta(days=1), BY)).key
        with pytest.raises(DBAPIError):
            if action is KeyAction.CREATE:
                await keys.issue("lost", READ, timedelta(days=1), refused)
            else:
                await keys.revoke(key.id, refused)
        (stored,) = await keys.all()
        return stored


@pytest.mark.parametrize("action", list(KeyAction))
def test_a_change_that_cannot_be_recorded_does_not_happen(
    postgres_settings: PostgresSettings, action: KeyAction
) -> None:
    stored = asyncio.run(change_with_a_refused_record(postgres_settings, action))
    assert (stored.name, stored.revoked_at) == ("kept", None)


async def change_the_audit_table(settings: PostgresSettings, sql: str) -> None:
    await migrate_postgres(settings)
    async with postgres_engine(settings) as engine, engine.begin() as connection:
        await connection.execute(text(sql))


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE api_key_audit SET actor = 'x'",
        "DELETE FROM api_key_audit",
        "TRUNCATE api_key_audit",
    ],
)
def test_the_audit_table_is_append_only(postgres_settings: PostgresSettings, sql: str) -> None:
    with pytest.raises(DBAPIError, match="append-only"):
        asyncio.run(change_the_audit_table(postgres_settings, sql))


async def find_after_uses(settings: PostgresSettings) -> tuple[StoredKey | None, StoredKey | None]:
    await migrate_postgres(settings)
    async with postgres_engine(settings) as engine:
        store = PostgresApiKeyStore(engine)
        issued = await ApiKeys(store, lambda: NOW).issue("ci", READ, timedelta(days=1), BY)
        minute = timedelta(minutes=1)
        for seconds in (0, 59, 60, 61):
            await store.record_use(issued.key.id, NOW + timedelta(seconds=seconds), minute)
        return await store.find(issued.key.id), await store.find("unknown1")


def test_a_found_key_carries_its_digest_and_a_use_per_minute(
    postgres_settings: PostgresSettings,
) -> None:
    found, unknown = asyncio.run(find_after_uses(postgres_settings))
    assert found is not None
    assert unknown is None
    assert len(found.digest) == 32
    assert found.key.last_used_at == NOW + timedelta(seconds=60)


async def find_without_a_server(settings: PostgresSettings) -> None:
    async with postgres_engine(settings) as engine:
        await PostgresApiKeyStore(engine).find("abcd1234")


def test_an_unreachable_database_makes_the_key_store_unavailable(unused_tcp_port: int) -> None:
    settings = PostgresSettings(port=unused_tcp_port)
    with pytest.raises(KeyStoreUnavailableError):
        asyncio.run(find_without_a_server(settings))


async def concurrent_claims(settings: PostgresSettings) -> list[bool]:
    await migrate_postgres(settings)
    async with postgres_engine(settings) as engine:
        ledger = PostgresDeliveryLedger(engine)
        claims = [ledger.claim(DIGEST, NOW, NOW - WINDOW) for _ in range(5)]
        return list(await asyncio.gather(*claims))


def test_of_concurrent_claims_of_one_body_exactly_one_is_first(
    postgres_settings: PostgresSettings,
) -> None:
    assert sorted(asyncio.run(concurrent_claims(postgres_settings))) == [False] * 4 + [True]


async def claims_over_time(settings: PostgresSettings) -> tuple[list[bool], list[bytes]]:
    await migrate_postgres(settings)
    async with postgres_engine(settings) as engine:
        ledger = PostgresDeliveryLedger(engine)
        claims = []
        for at in (NOW, NOW + WINDOW - timedelta(seconds=1), NOW + WINDOW):
            claims.append(await ledger.claim(DIGEST, at, at - WINDOW))
        await ledger.release(DIGEST)
        claims.append(await ledger.claim(DIGEST, NOW + WINDOW, NOW))
        await ledger.claim(b"o" * 32, NOW, NOW - WINDOW)
        await ledger.purge(NOW)
        async with engine.connect() as connection:
            kept = await connection.scalars(select(WEBHOOK_DELIVERIES.c.body_sha256))
            return claims, list(kept)


def test_a_body_is_first_again_after_the_window_or_a_release_and_purged_once_old(
    postgres_settings: PostgresSettings,
) -> None:
    claims, kept = asyncio.run(claims_over_time(postgres_settings))
    assert claims == [True, False, True, True]
    assert kept == [DIGEST]


async def claim_without_a_server(settings: PostgresSettings) -> None:
    async with postgres_engine(settings) as engine:
        await PostgresDeliveryLedger(engine).claim(DIGEST, NOW, NOW - WINDOW)


def test_an_unreachable_database_makes_the_ledger_unavailable(unused_tcp_port: int) -> None:
    with pytest.raises(DeliveryLedgerUnavailableError):
        asyncio.run(claim_without_a_server(PostgresSettings(port=unused_tcp_port)))


async def migrate_behind_a_held_lock(
    settings: PostgresSettings,
) -> tuple[bool, list[str], str | None]:
    async with postgres_engine(settings) as engine, engine.connect() as holder:
        async with holder.begin():
            await holder.execute(MIGRATION_LOCK)
            migration = asyncio.create_task(migrate_postgres(settings))
            await asyncio.sleep(HELD_SECONDS)
            waited = not migration.done()
            tables = await holder.run_sync(lambda connection: inspect(connection).get_table_names())
        return waited, tables, await migration


def test_a_second_migration_waits_for_the_first(postgres_settings: PostgresSettings) -> None:
    waited, tables, revision = asyncio.run(migrate_behind_a_held_lock(postgres_settings))
    assert (waited, tables, revision) == (True, [], HEAD)


async def add_column_while_the_table_is_read(
    settings: PostgresSettings, ini: Path
) -> subprocess.CompletedProcess[str]:
    async with postgres_engine(settings) as engine, engine.connect() as reader, reader.begin():
        await reader.execute(text("LOCK TABLE api_keys IN ACCESS SHARE MODE"))
        return await asyncio.to_thread(alembic_run, settings, "upgrade", "head", config=ini)


def test_ddl_gives_up_on_a_busy_table_after_the_lock_timeout(
    postgres_settings: PostgresSettings, tmp_path: Path
) -> None:
    settings = postgres_settings.model_copy(update={"migration_lock_timeout_s": 0.2})
    ini = scratch_alembic(tmp_path)
    alembic(settings, "upgrade", "head", config=ini)
    (tmp_path / "migrations" / "versions" / "0004_note.py").write_text(ADD_COLUMN)
    started = time.monotonic()
    finished = asyncio.run(add_column_while_the_table_is_read(settings, ini))
    assert finished.returncode != 0
    assert "lock timeout" in finished.stderr
    assert time.monotonic() - started < MAX_TIMEOUT_SECONDS


async def move_version_table_to_public(settings: PostgresSettings) -> None:
    async with postgres_engine(settings) as engine, engine.begin() as connection:
        await connection.execute(text("ALTER TABLE migrations.alembic_version SET SCHEMA public"))


async def version_table_schemas(settings: PostgresSettings) -> set[str]:
    async with postgres_engine(settings) as engine, engine.connect() as connection:
        result = await connection.execute(
            text("SELECT schemaname FROM pg_tables WHERE tablename = 'alembic_version'")
        )
        return set(result.scalars())


def test_a_database_migrated_before_the_migrations_schema_keeps_its_revision(
    postgres_settings: PostgresSettings,
) -> None:
    asyncio.run(migrate_postgres(postgres_settings))
    asyncio.run(move_version_table_to_public(postgres_settings))
    assert asyncio.run(migrate_postgres(postgres_settings)) == HEAD
    assert asyncio.run(version_table_schemas(postgres_settings)) == {"migrations"}


async def drop_other_connections(settings: PostgresSettings) -> None:
    async with postgres_engine(settings) as engine, engine.connect() as connection:
        await connection.execute(
            text(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                "WHERE datname = current_database() AND pid <> pg_backend_pid()"
            )
        )


async def find_after_the_connection_drops(settings: PostgresSettings) -> StoredKey | None:
    await migrate_postgres(settings)
    async with postgres_engine(settings) as engine:
        store = PostgresApiKeyStore(engine)
        await store.find("unknown1")
        await drop_other_connections(settings)
        return await store.find("unknown1")


def test_a_dropped_connection_is_replaced_before_use(postgres_settings: PostgresSettings) -> None:
    assert asyncio.run(find_after_the_connection_drops(postgres_settings)) is None
