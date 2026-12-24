import argparse
import sys
from collections.abc import Callable, Sequence
from datetime import datetime, timedelta

from tandemetry.auth.api_keys import (
    ID_PATTERN,
    MAX_ACTOR_LENGTH,
    MAX_NAME_LENGTH,
    MAX_REASON_LENGTH,
    ApiKey,
    ApiKeys,
    Authorship,
    KeyChange,
    Revocation,
    Scope,
    contains_key,
)
from tandemetry.cli.base import Command, CommandError, reported_failures
from tandemetry.clock import Clock, utc_now
from tandemetry.settings import PostgresSettings
from tandemetry.storage.postgres_api_keys import KeyStoreFactory, postgres_api_key_store

DEFAULT_LIFETIME_DAYS = 90
MAX_LIFETIME_DAYS = 3650
LIST_HEADER = ("ID", "NAME", "SCOPES", "CREATED UTC", "EXPIRES UTC", "STATUS", "LAST USED UTC")
HISTORY_HEADER = (
    "AT UTC",
    "ACTION",
    "OUTCOME",
    "ID",
    "NAME",
    "SCOPES",
    "EXPIRES UTC",
    "ACTOR",
    "DATABASE USER",
    "REASON",
)
NEVER = "-"


def minutes(moment: datetime | None) -> str:
    """A UTC time to the minute, or `-` when there is none."""
    return NEVER if moment is None else moment.strftime("%Y-%m-%d %H:%M")


def aligned(rows: Sequence[Sequence[str]]) -> str:
    """Rows as left-aligned columns two spaces apart."""
    widths = [max(map(len, column)) for column in zip(*rows, strict=True)]
    return "\n".join(
        "  ".join(cell.ljust(width) for cell, width in zip(row, widths, strict=True)).rstrip()
        for row in rows
    )


def key_table(keys: Sequence[ApiKey], now: datetime) -> str:
    """Keys as aligned columns under a header; secrets are never stored, so never shown."""
    rows = [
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
    return aligned([LIST_HEADER, *rows])


def history_table(changes: Sequence[KeyChange]) -> str:
    """Recorded key changes as aligned columns under a header."""
    rows = [
        (
            change.at.strftime("%Y-%m-%d %H:%M:%S"),
            change.action,
            change.outcome,
            change.key_id,
            change.name or NEVER,
            ",".join(sorted(change.scopes)) or NEVER,
            minutes(change.expires_at),
            change.authorship.actor,
            change.database_user,
            change.authorship.reason or NEVER,
        )
        for change in changes
    ]
    return aligned([HISTORY_HEADER, *rows])


def lifetime(text: str) -> timedelta:
    """A positive number of days as a key lifetime."""
    days = int(text)
    if not 1 <= days <= MAX_LIFETIME_DAYS:
        raise argparse.ArgumentTypeError(f"needs 1 to {MAX_LIFETIME_DAYS} days")
    return timedelta(days=days)


def one_line(max_length: int) -> Callable[[str], str]:
    """A parser of text that is not blank, prints on one line and fits the stored column."""

    def parse(text: str) -> str:
        line = text.strip()
        if not 1 <= len(line) <= max_length or not line.isprintable():
            raise argparse.ArgumentTypeError(f"needs 1 to {max_length} printable characters")
        if contains_key(line):
            raise argparse.ArgumentTypeError("holds a whole API key; name it by its id instead")
        return line

    return parse


def key_id(text: str) -> str:
    """A key id; anything else is refused without repeating it, as it may be a whole key."""
    if ID_PATTERN.fullmatch(text) is None:
        raise argparse.ArgumentTypeError("needs the 8-character id that `list` shows, not the key")
    return text


def add_authorship(parser: argparse.ArgumentParser) -> None:
    """The options that say who makes a change and why."""
    parser.add_argument(
        "--actor",
        required=True,
        type=one_line(MAX_ACTOR_LENGTH),
        help="who makes this change; recorded as given, not verified",
    )
    parser.add_argument(
        "--reason", type=one_line(MAX_REASON_LENGTH), help="why, for example a ticket"
    )


class ApiKeysCommand(Command):
    help = "create, list and revoke API keys for the Metrics API, and show who did"

    def __init__(
        self,
        settings: PostgresSettings,
        open_store: KeyStoreFactory = postgres_api_key_store,
        clock: Clock = utc_now,
    ) -> None:
        self._settings = settings
        self._open_store = open_store
        self._clock = clock

    def configure(self, parser: argparse.ArgumentParser) -> None:
        actions = parser.add_subparsers(dest="action", required=True)
        create = actions.add_parser("create", help="create a key and print it once")
        create.add_argument(
            "--name",
            required=True,
            type=one_line(MAX_NAME_LENGTH),
            help="who or what uses the key",
        )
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
        add_authorship(create)
        actions.add_parser("list", help="list keys without their secrets")
        actions.add_parser("history", help="show who created and revoked keys, and when")
        revoke = actions.add_parser("revoke", help="revoke a key by its id")
        revoke.add_argument("id", type=key_id)
        add_authorship(revoke)

    async def run(self, arguments: argparse.Namespace) -> None:
        with reported_failures(postgres=self._settings):
            async with self._open_store(self._settings) as store:
                keys = ApiKeys(store, self._clock)
                match arguments.action:
                    case "create":
                        scopes = frozenset(arguments.scopes or [Scope.METRICS_READ])
                        issued = await keys.issue(
                            arguments.name,
                            scopes,
                            arguments.lifetime,
                            Authorship(arguments.actor, arguments.reason),
                        )
                        print(issued.plaintext)
                        print(
                            f"key {issued.key.id} expires {minutes(issued.key.expires_at)} UTC; "
                            "store it now, it is not shown again",
                            file=sys.stderr,
                        )
                    case "list":
                        print(key_table(await keys.all(), self._clock()))
                    case "history":
                        print(history_table(await keys.history()))
                    case "revoke":
                        outcome = await keys.revoke(
                            arguments.id, Authorship(arguments.actor, arguments.reason)
                        )
                        if outcome is Revocation.UNKNOWN:
                            raise CommandError(f"no API key {arguments.id}")
                        print(f"key {arguments.id}: {outcome}")
