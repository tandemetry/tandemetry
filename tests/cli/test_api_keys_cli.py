import argparse
import asyncio
import re
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

import pytest
from pydantic import SecretStr

from tandemetry.auth.api_keys import ApiKeyStore, KeyStatus, Revocation
from tandemetry.cli.api_keys import ApiKeysCommand
from tandemetry.cli.base import Cli, CommandError
from tandemetry.settings import PostgresSettings
from tests.fakes import FakeApiKeyStore

NOW = datetime(2026, 12, 17, 9, 30, tzinfo=UTC)
BY = ["--actor", "olena"]
KEY = re.compile(r"tdm_([a-z0-9]{8})_[A-Za-z0-9]{32}")


def command_on(store: FakeApiKeyStore) -> ApiKeysCommand:
    @asynccontextmanager
    async def open_store(settings: PostgresSettings) -> AsyncIterator[ApiKeyStore]:
        yield store

    return ApiKeysCommand(PostgresSettings(), open_store, lambda: NOW)


def run(store: FakeApiKeyStore, argv: Sequence[str]) -> int:
    return Cli("0", {"api-keys": command_on(store)}).run(["api-keys", *argv])


def test_create_prints_the_key_once_and_stores_its_digest(
    capsys: pytest.CaptureFixture[str],
) -> None:
    store = FakeApiKeyStore()
    assert run(store, ["create", "--name", "slack", "--expires-in-days", "30", *BY]) == 0
    output = capsys.readouterr()
    match = KEY.fullmatch(output.out.strip())
    assert match is not None
    assert output.err.strip() == (
        f"key {match[1]} expires 2027-01-16 09:30 UTC; store it now, it is not shown again"
    )
    (key,) = store.keys.values()
    assert (key.name, sorted(key.scopes), key.expires_at) == (
        "slack",
        ["metrics:read"],
        NOW + timedelta(days=30),
    )


def test_list_shows_status_and_never_the_secret(capsys: pytest.CaptureFixture[str]) -> None:
    store = FakeApiKeyStore()
    run(store, ["create", "--name", "slack", *BY])
    plaintext = capsys.readouterr().out.strip()
    key_id = plaintext.split("_")[1]
    run(store, ["revoke", key_id, *BY])
    capsys.readouterr()

    assert run(store, ["list"]) == 0
    header, row = capsys.readouterr().out.splitlines()
    assert re.split(r"\s{2,}", header) == [
        "ID",
        "NAME",
        "SCOPES",
        "CREATED UTC",
        "EXPIRES UTC",
        "STATUS",
        "LAST USED UTC",
    ]
    assert row.split() == [
        key_id,
        "slack",
        "metrics:read",
        "2026-12-17",
        "09:30",
        "2027-03-17",
        "09:30",
        KeyStatus.REVOKED,
        "-",
    ]
    assert plaintext.split("_")[2] not in row


def test_revoke_reports_a_repeat_and_fails_on_an_unknown_id(
    capsys: pytest.CaptureFixture[str],
) -> None:
    store = FakeApiKeyStore()
    run(store, ["create", "--name", "ci", *BY])
    key_id = capsys.readouterr().out.split("_")[1]

    assert [run(store, ["revoke", key_id, *BY]) for _ in range(2)] == [0, 0]
    assert capsys.readouterr().out.splitlines() == [
        f"key {key_id}: {Revocation.REVOKED}",
        f"key {key_id}: {Revocation.ALREADY_REVOKED}",
    ]
    assert run(store, ["revoke", "missing1", *BY]) == 1
    assert capsys.readouterr().err.strip() == "tandemetry api-keys: no API key missing1"


@pytest.mark.parametrize(
    "argv",
    [
        ["create", *BY],
        ["create", "--name", "  ", *BY],
        ["create", "--name", "x" * 201, *BY],
        ["create", "--name", "x", "--expires-in-days", "0", *BY],
        ["create", "--name", "x", "--expires-in-days", "3651", *BY],
        ["create", "--name", "x", "--expires-in-days", "1000000000", *BY],
        ["create", "--name", "x"],
        ["create", "--name", "x", "--actor", " "],
        ["create", "--name", "x", "--actor", "x" * 201],
        ["create", "--name", "x", "--actor", "a\nb"],
        ["create", "--name", "x", *BY, "--reason", "x" * 501],
    ],
)
def test_invalid_create_arguments_are_refused(argv: list[str]) -> None:
    store = FakeApiKeyStore()
    assert run(store, argv) == 2
    assert store.keys == {}


def test_an_unreachable_database_is_one_line_without_the_password(unused_tcp_port: int) -> None:
    settings = PostgresSettings(port=unused_tcp_port, password=SecretStr("secret"))
    command = ApiKeysCommand(settings)
    arguments = argparse.Namespace(action="list")
    with pytest.raises(CommandError, match=f"PostgreSQL at localhost:{unused_tcp_port}") as error:
        asyncio.run(command.run(arguments))
    assert "secret" not in str(error.value)


def test_the_largest_lifetime_and_longest_name_are_issued(
    capsys: pytest.CaptureFixture[str],
) -> None:
    store = FakeApiKeyStore()
    assert (
        run(store, ["create", "--name", " " + "n" * 200 + " ", "--expires-in-days", "3650", *BY])
        == 0
    )
    (key,) = store.keys.values()
    assert (key.name, key.expires_at) == ("n" * 200, NOW + timedelta(days=3650))


def test_history_shows_who_changed_a_key_and_why(capsys: pytest.CaptureFixture[str]) -> None:
    store = FakeApiKeyStore()
    run(store, ["create", "--name", "ci", *BY, "--reason", "SEC-7"])
    secret = capsys.readouterr().out.strip().split("_")[2]
    (key_id,) = store.keys
    run(store, ["revoke", key_id, "--actor", "taras"])
    run(store, ["revoke", "missing1", "--actor", "taras"])
    capsys.readouterr()

    assert run(store, ["history"]) == 0
    output = capsys.readouterr().out
    now, expires, user = "2026-12-17 09:30:00", "2027-03-17 09:30", "tandemetry_serve"
    assert [re.split(r"\s{2,}", line) for line in output.splitlines()[1:]] == [
        [now, "create", "created", key_id, "ci", "metrics:read", expires, "olena", user, "SEC-7"],
        [now, "revoke", "revoked", key_id, "ci", "metrics:read", expires, "taras", user, "-"],
        [now, "revoke", "unknown", "missing1", "-", "-", "-", "taras", user, "-"],
    ]
    assert secret not in output


def test_a_revocation_without_an_actor_is_refused() -> None:
    store = FakeApiKeyStore()
    assert run(store, ["revoke", "abcd1234"]) == 2
    assert store.changes == []


def test_a_whole_key_given_as_an_id_is_neither_recorded_nor_repeated(
    capsys: pytest.CaptureFixture[str],
) -> None:
    store = FakeApiKeyStore()
    secret = "Z9" * 16
    assert run(store, ["revoke", f"tdm_abcd1234_{secret}", *BY]) == 2
    assert store.changes == []
    assert secret not in capsys.readouterr().err


@pytest.mark.parametrize("option", ["--name", "--actor", "--reason"])
def test_a_whole_key_inside_free_text_is_neither_recorded_nor_repeated(
    option: str, capsys: pytest.CaptureFixture[str]
) -> None:
    store = FakeApiKeyStore()
    secret = "Z9" * 16
    leaked = [option, f"leaked tdm_abcd1234_{secret}"]
    assert run(store, ["create", "--name", "x", *BY, *leaked]) == 2
    assert (store.keys, store.changes) == ({}, [])
    assert secret not in capsys.readouterr().err
