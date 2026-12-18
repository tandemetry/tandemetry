from collections.abc import AsyncIterator, Callable, Iterator, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager, contextmanager
from datetime import datetime, timedelta

from sqlalchemy import RowMapping, insert, or_, select, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine

from tandemetry.auth.api_keys import (
    ApiKey,
    ApiKeyStore,
    KeyStoreUnavailableError,
    Revocation,
    Scope,
    StoredKey,
)
from tandemetry.settings import PostgresSettings
from tandemetry.storage.postgres import postgres_engine
from tandemetry.storage.postgres_schema import API_KEYS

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


@contextmanager
def unavailable_on_failure() -> Iterator[None]:
    """Report a failed PostgreSQL call as an unavailable key store."""
    try:
        yield
    except (SQLAlchemyError, OSError) as error:
        raise KeyStoreUnavailableError(str(error).splitlines()[0]) from error


class PostgresApiKeyStore:
    """API keys in the `api_keys` table, secrets as SHA-256 digests only."""

    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def add(self, key: ApiKey, digest: bytes) -> None:
        async with self._engine.begin() as connection:
            await connection.execute(
                insert(API_KEYS).values(
                    id=key.id,
                    name=key.name,
                    secret_sha256=digest,
                    scopes=sorted(key.scopes),
                    created_at=key.created_at,
                    expires_at=key.expires_at,
                )
            )

    async def all(self) -> Sequence[ApiKey]:
        async with self._engine.connect() as connection:
            rows = await connection.execute(
                select(*KEY_COLUMNS).order_by(API_KEYS.c.created_at, API_KEYS.c.id)
            )
            return [api_key(row) for row in rows.mappings()]

    async def revoke(self, key_id: str, at: datetime) -> Revocation:
        async with self._engine.begin() as connection:
            revoked = await connection.execute(
                update(API_KEYS)
                .where(API_KEYS.c.id == key_id, API_KEYS.c.revoked_at.is_(None))
                .values(revoked_at=at)
                .returning(API_KEYS.c.id)
            )
            if revoked.first() is not None:
                return Revocation.REVOKED
            known = await connection.execute(select(API_KEYS.c.id).where(API_KEYS.c.id == key_id))
            return Revocation.ALREADY_REVOKED if known.first() else Revocation.UNKNOWN

    async def find(self, key_id: str) -> StoredKey | None:
        with unavailable_on_failure():
            async with self._engine.connect() as connection:
                rows = await connection.execute(
                    select(*KEY_COLUMNS, API_KEYS.c.secret_sha256).where(API_KEYS.c.id == key_id)
                )
                row = rows.mappings().first()
        return None if row is None else StoredKey(api_key(row), row["secret_sha256"])

    async def record_use(self, key_id: str, at: datetime, interval: timedelta) -> None:
        with unavailable_on_failure():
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
        async with engine.connect():
            pass
        yield PostgresApiKeyStore(engine)
