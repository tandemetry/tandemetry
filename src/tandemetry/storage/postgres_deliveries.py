from datetime import datetime

from sqlalchemy import delete
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncEngine

from tandemetry.ingest.github.ports import DeliveryLedgerUnavailableError
from tandemetry.storage.postgres import failures_as
from tandemetry.storage.postgres_schema import WEBHOOK_DELIVERIES

DELIVERY = WEBHOOK_DELIVERIES.c


class PostgresDeliveryLedger:
    """Received webhook bodies by SHA-256 in the `webhook_deliveries` table."""

    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def claim(self, digest: bytes, at: datetime, seen_after: datetime) -> bool:
        statement = (
            insert(WEBHOOK_DELIVERIES)
            .values(body_sha256=digest, received_at=at)
            .on_conflict_do_update(
                index_elements=[DELIVERY.body_sha256],
                set_={DELIVERY.received_at: at},
                where=DELIVERY.received_at <= seen_after,
            )
            .returning(DELIVERY.body_sha256)
        )
        with failures_as(DeliveryLedgerUnavailableError):
            async with self._engine.begin() as connection:
                claimed = await connection.execute(statement)
                return claimed.first() is not None

    async def release(self, digest: bytes) -> None:
        with failures_as(DeliveryLedgerUnavailableError):
            async with self._engine.begin() as connection:
                await connection.execute(
                    delete(WEBHOOK_DELIVERIES).where(DELIVERY.body_sha256 == digest)
                )

    async def purge(self, before: datetime) -> None:
        with failures_as(DeliveryLedgerUnavailableError):
            async with self._engine.begin() as connection:
                await connection.execute(
                    delete(WEBHOOK_DELIVERIES).where(DELIVERY.received_at <= before)
                )
