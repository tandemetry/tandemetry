from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import datetime, timedelta

from sqlalchemy import RowMapping, insert, or_, select, update
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from tandemetry.auth.api_keys import (
    KEY_CREATED,
    ApiKey,
    ApiKeyStore,
    Authorship,
    KeyAction,
    KeyChange,
    KeyStoreUnavailableError,
    Revocation,
    Scope,
    StoredKey,
)
from tandemetry.settings import PostgresSettings
from tandemetry.storage.postgres import failures_as, postgres_engine, require_connection
from tandemetry.storage.postgres_schema import API_KEY_AUDIT, API_KEYS

KeyStoreFactory = Callable[[PostgresSettings], AbstractAsyncContextManager[ApiKeyStore]]

KEY_COLUMNS = (
    API_KEYS.c.id,
    API_KEYS.c.name,
    API_KEYS.c.scopes,
    API_KEYS.c.created_at,
    API_KEYS.c.expires_at,
    API_KEYS.c.revoked_at,
    API_KEYS.c.last_used_at,
)


def api_key(row: RowMapping) -> ApiKey:
    """The key stored in an `api_keys` row."""
    return ApiKey(
        id=row["id"],
        name=row["name"],
        scopes=frozenset(Scope(scope) for scope in row["scopes"]),
        created_at=row["created_at"],
        expires_at=row["expires_at"],
        revoked_at=row["revoked_at"],
        last_used_at=row["last_used_at"],
    )


def key_change(row: RowMapping) -> KeyChange:
    """The change recorded in an `api_key_audit` row."""
    return KeyChange(
        at=row["at"],
        action=row["action"],
        outcome=row["outcome"],
        key_id=row["key_id"],
        name=row["name"],
        scopes=frozenset(row["scopes"]),
        expires_at=row["expires_at"],
        authorship=Authorship(row["actor"], row["reason"]),
        database_user=row["database_user"],
    )


async def record_change(
    connection: AsyncConnection,
    action: KeyAction,
    outcome: str,
    key_id: str,
    key: RowMapping | None,
    at: datetime,
    authorship: Authorship,
) -> None:
    """Append a change, or an attempt at one, to the audit table within the open transaction."""
    await connection.execute(
        insert(API_KEY_AUDIT).values(
            at=at,
            action=action,
            outcome=outcome,
            key_id=key_id,
            name=None if key is None else key["name"],
            scopes=[] if key is None else key["scopes"],
            expires_at=None if key is None else key["expires_at"],
            actor=authorship.actor,
            reason=authorship.reason,
        )
    )


class PostgresApiKeyStore:
    """API keys in `api_keys`, secrets as SHA-256 digests only, changes in `api_key_audit`."""

    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def add(self, key: ApiKey, digest: bytes, authorship: Authorship) -> None:
        async with self._engine.begin() as connection:
            created = await connection.execute(
                insert(API_KEYS)
                .values(
                    id=key.id,
                    name=key.name,
                    secret_sha256=digest,
                    scopes=sorted(key.scopes),
                    created_at=key.created_at,
                    expires_at=key.expires_at,
                )
                .returning(*KEY_COLUMNS)
            )
            row = created.mappings().one()
            await record_change(
                connection, KeyAction.CREATE, KEY_CREATED, key.id, row, key.created_at, authorship
            )

    async def all(self) -> Sequence[ApiKey]:
        async with self._engine.connect() as connection:
            rows = await connection.execute(
                select(*KEY_COLUMNS).order_by(API_KEYS.c.created_at, API_KEYS.c.id)
            )
            return [api_key(row) for row in rows.mappings()]

    async def revoke(self, key_id: str, at: datetime, authorship: Authorship) -> Revocation:
        async with self._engine.begin() as connection:
            revoked = await connection.execute(
                update(API_KEYS)
                .where(API_KEYS.c.id == key_id, API_KEYS.c.revoked_at.is_(None))
                .values(revoked_at=at)
                .returning(*KEY_COLUMNS)
            )
            row = revoked.mappings().first()
            outcome = Revocation.REVOKED
            if row is None:
                known = await connection.execute(
                    select(*KEY_COLUMNS).where(API_KEYS.c.id == key_id)
                )
                row = known.mappings().first()
                outcome = Revocation.UNKNOWN if row is None else Revocation.ALREADY_REVOKED
            await record_change(connection, KeyAction.REVOKE, outcome, key_id, row, at, authorship)
            return outcome

    async def history(self) -> Sequence[KeyChange]:
        async with self._engine.connect() as connection:
            rows = await connection.execute(select(API_KEY_AUDIT).order_by(API_KEY_AUDIT.c.id))
            return [key_change(row) for row in rows.mappings()]

    async def find(self, key_id: str) -> StoredKey | None:
        with failures_as(KeyStoreUnavailableError):
            async with self._engine.connect() as connection:
                rows = await connection.execute(
                    select(*KEY_COLUMNS, API_KEYS.c.secret_sha256).where(API_KEYS.c.id == key_id)
                )
                row = rows.mappings().first()
        return None if row is None else StoredKey(api_key(row), row["secret_sha256"])

    async def record_use(self, key_id: str, at: datetime, interval: timedelta) -> None:
        with failures_as(KeyStoreUnavailableError):
            async with self._engine.begin() as connection:
                await connection.execute(
                    update(API_KEYS)
                    .where(
                        API_KEYS.c.id == key_id,
                        or_(
                            API_KEYS.c.last_used_at.is_(None),
                            API_KEYS.c.last_used_at <= at - interval,
                        ),
                    )
                    .values(last_used_at=at)
                )


@asynccontextmanager
async def postgres_api_key_store(settings: PostgresSettings) -> AsyncIterator[ApiKeyStore]:
    """The API key store in the configured PostgreSQL database, reachable when the block starts."""
    async with postgres_engine(settings) as engine:
        await require_connection(engine)
        yield PostgresApiKeyStore(engine)
