import argparse
import sys
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import datetime, timedelta

from tandemetry.auth.api_keys import (
    MAX_NAME_LENGTH,
    ApiKey,
    ApiKeys,
    ApiKeyStore,
    Revocation,
    Scope,
)
from tandemetry.cli.base import Command, CommandError, reported_failures
from tandemetry.clock import Clock, utc_now
from tandemetry.settings import PostgresSettings
from tandemetry.storage.postgres import postgres_engine
from tandemetry.storage.postgres_api_keys import PostgresApiKeyStore

DEFAULT_LIFETIME_DAYS = 90
MAX_LIFETIME_DAYS = 3650
LIST_HEADER = ("ID", "NAME", "SCOPES", "CREATED UTC", "EXPIRES UTC", "STATUS", "LAST USED UTC")
NEVER = "-"

StoreFactory = Callable[[PostgresSettings], AbstractAsyncContextManager[ApiKeyStore]]


@asynccontextmanager
async def postgres_api_key_store(settings: PostgresSettings) -> AsyncIterator[ApiKeyStore]:
    """The API key store in the configured PostgreSQL database, open for the block."""
    async with postgres_engine(settings) as engine:
        yield PostgresApiKeyStore(engine)


def minutes(moment: datetime | None) -> str:
    """A UTC time to the minute, or `-` when there is none."""
    return NEVER if moment is None else moment.strftime("%Y-%m-%d %H:%M")


def key_table(keys: Sequence[ApiKey], now: datetime) -> str:
    """Keys as aligned columns under a header; secrets are never stored, so never shown."""
    rows = [LIST_HEADER] + [
        (
            key.id,
            key.name,
            ",".join(sorted(key.scopes)),
            minutes(key.created_at),
            minutes(key.expires_at),
            key.status(now),
            minutes(key.last_used_at),
        )
        for key in keys
    ]
    widths = [max(len(row[column]) for row in rows) for column in range(len(LIST_HEADER))]
    return "\n".join(
        "  ".join(cell.ljust(width) for cell, width in zip(row, widths, strict=True)).rstrip()
        for row in rows
    )


def lifetime(text: str) -> timedelta:
    """A positive number of days as a key lifetime."""
    days = int(text)
    if not 1 <= days <= MAX_LIFETIME_DAYS:
        raise argparse.ArgumentTypeError(f"needs 1 to {MAX_LIFETIME_DAYS} days")
    return timedelta(days=days)


def key_name(text: str) -> str:
    """A key name that is not blank and fits the stored column."""
    name = text.strip()
    if not 1 <= len(name) <= MAX_NAME_LENGTH:
        raise argparse.ArgumentTypeError(f"needs 1 to {MAX_NAME_LENGTH} characters")
    return name


class ApiKeysCommand(Command):
    help = "create, list and revoke API keys for the Metrics API"

    def __init__(
        self,
        settings: PostgresSettings,
        open_store: StoreFactory = postgres_api_key_store,
        clock: Clock = utc_now,
    ) -> None:
        self._settings = settings
        self._open_store = open_store
        self._clock = clock

    def configure(self, parser: argparse.ArgumentParser) -> None:
        actions = parser.add_subparsers(dest="action", required=True)
        create = actions.add_parser("create", help="create a key and print it once")
        create.add_argument("--name", required=True, type=key_name, help="who or what uses the key")
        create.add_argument(
            "--scope",
            dest="scopes",
            action="append",
            choices=list(Scope),
            type=Scope,
            help=f"may repeat; default {Scope.METRICS_READ}",
        )
        create.add_argument(
            "--expires-in-days",
            dest="lifetime",
            type=lifetime,
            default=timedelta(days=DEFAULT_LIFETIME_DAYS),
            help=f"default {DEFAULT_LIFETIME_DAYS}",
        )
        actions.add_parser("list", help="list keys without their secrets")
        revoke = actions.add_parser("revoke", help="revoke a key by its id")
        revoke.add_argument("id")

    async def run(self, arguments: argparse.Namespace) -> None:
        with reported_failures(postgres=self._settings):
            async with self._open_store(self._settings) as store:
                keys = ApiKeys(store, self._clock)
                match arguments.action:
                    case "create":
                        scopes = frozenset(arguments.scopes or [Scope.METRICS_READ])
                        issued = await keys.issue(arguments.name, scopes, arguments.lifetime)
                        print(issued.plaintext)
                        print(
                            f"key {issued.key.id} expires {minutes(issued.key.expires_at)} UTC; "
                            "store it now, it is not shown again",
                            file=sys.stderr,
                        )
                    case "list":
                        print(key_table(await keys.all(), self._clock()))
                    case "revoke":
                        outcome = await keys.revoke(arguments.id)
                        if outcome is Revocation.UNKNOWN:
                            raise CommandError(f"no API key {arguments.id}")
                        print(f"key {arguments.id}: {outcome}")
