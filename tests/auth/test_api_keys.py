import asyncio
from datetime import UTC, datetime, timedelta

import pytest

from tandemetry.auth.api_keys import (
    ApiKey,
    ApiKeys,
    KeyStatus,
    PresentedKey,
    Revocation,
    Scope,
    presented_key,
    random_text,
    secret_digest,
)
from tests.fakes import FakeApiKeyStore

NOW = datetime(2026, 12, 17, 9, 0, tzinfo=UTC)
READ = frozenset({Scope.METRICS_READ})


def issued(store: FakeApiKeyStore, lifetime: timedelta = timedelta(days=90)) -> str:
    keys = ApiKeys(store, lambda: NOW)
    return asyncio.run(keys.issue("slack report", READ, lifetime)).plaintext


def test_an_issued_key_parses_back_to_its_stored_id_and_digest() -> None:
    store = FakeApiKeyStore()
    presented = presented_key(issued(store))
    assert presented is not None
    assert store.digests == {presented.id: secret_digest(presented.secret)}
    assert store.keys[presented.id] == ApiKey(
        presented.id, "slack report", READ, NOW, NOW + timedelta(days=90)
    )


def test_the_store_never_receives_the_secret() -> None:
    store = FakeApiKeyStore()
    plaintext = issued(store)
    presented = presented_key(plaintext)
    assert presented is not None
    assert presented.secret not in repr((store.keys, store.digests))


def test_keys_come_from_the_injected_randomness() -> None:
    store = FakeApiKeyStore()
    keys = ApiKeys(store, lambda: NOW, lambda alphabet, length: alphabet[0] * length)
    plaintext = asyncio.run(keys.issue("ci", READ, timedelta(days=1))).plaintext
    assert plaintext == "tdm_aaaaaaaa_" + "a" * 32


def test_random_text_uses_only_the_alphabet_at_the_length() -> None:
    text = random_text("xy", 64)
    assert len(text) == 64
    assert set(text) <= {"x", "y"}


@pytest.mark.parametrize(
    "text",
    [
        "",
        "tdm_abcd1234",
        "tdm_ABCD1234_" + "a" * 32,
        "tdm_abcd1234_" + "a" * 31,
        "tdm_abcd1234_" + "a" * 33,
        "xyz_abcd1234_" + "a" * 32,
        "tdm_abcd1234_" + "a" * 31 + "-",
    ],
)
def test_anything_but_the_key_form_is_not_a_key(text: str) -> None:
    assert presented_key(text) is None


def test_the_key_form_splits_into_id_and_secret() -> None:
    assert presented_key("tdm_abcd1234_" + "Z9" * 16) == PresentedKey("abcd1234", "Z9" * 16)


@pytest.mark.parametrize(
    ("expires_at", "revoked_at", "status"),
    [
        (NOW + timedelta(seconds=1), None, KeyStatus.ACTIVE),
        (NOW, None, KeyStatus.EXPIRED),
        (NOW + timedelta(days=1), NOW, KeyStatus.REVOKED),
        (NOW - timedelta(days=1), NOW, KeyStatus.REVOKED),
    ],
)
def test_revocation_outranks_expiry(
    expires_at: datetime, revoked_at: datetime | None, status: KeyStatus
) -> None:
    key = ApiKey("abcd1234", "ci", READ, NOW - timedelta(days=2), expires_at, revoked_at)
    assert key.status(NOW) is status


def test_revoking_reports_each_outcome_and_keeps_the_first_time() -> None:
    store = FakeApiKeyStore()
    presented = presented_key(issued(store))
    assert presented is not None
    keys = ApiKeys(store, lambda: NOW)
    outcomes = [asyncio.run(keys.revoke(key_id)) for key_id in (presented.id, presented.id, "nope")]
    assert outcomes == [Revocation.REVOKED, Revocation.ALREADY_REVOKED, Revocation.UNKNOWN]
    assert store.keys[presented.id].revoked_at == NOW
