import asyncio
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import pytest

from tandemetry.auth.api_keys import (
    ApiKey,
    ApiKeys,
    Authorship,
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
BY = Authorship("olena@example.com", "SEC-7")


def issued(store: FakeApiKeyStore, lifetime: timedelta = timedelta(days=90)) -> str:
    keys = ApiKeys(store, lambda: NOW)
    return asyncio.run(keys.issue("slack report", READ, lifetime, BY)).plaintext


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
    plaintext = asyncio.run(keys.issue("ci", READ, timedelta(days=1), BY)).plaintext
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
    outcomes = [
        asyncio.run(keys.revoke(key_id, BY)) for key_id in (presented.id, presented.id, "nope")
    ]
    assert outcomes == [Revocation.REVOKED, Revocation.ALREADY_REVOKED, Revocation.UNKNOWN]
    assert store.keys[presented.id].revoked_at == NOW


def authenticate(store: FakeApiKeyStore, text: str, now: datetime = NOW) -> ApiKey | None:
    return asyncio.run(ApiKeys(store, lambda: now).authenticate(text))


def test_the_issued_key_authenticates_as_itself() -> None:
    store = FakeApiKeyStore()
    plaintext = issued(store)
    key = authenticate(store, plaintext)
    assert key is not None
    assert plaintext.startswith(f"tdm_{key.id}_")


@pytest.mark.parametrize(
    "tamper",
    [
        lambda text: text[:-1] + ("b" if text[-1] != "b" else "c"),
        lambda text: "tdm_zzzzzzzz_" + text.split("_")[2],
        lambda text: text + "a",
    ],
)
def test_a_wrong_secret_unknown_id_or_malformed_key_does_not_authenticate(
    tamper: Callable[[str], str],
) -> None:
    store = FakeApiKeyStore()
    assert authenticate(store, tamper(issued(store))) is None
    assert store.use_writes == []


def test_an_expired_or_revoked_key_does_not_authenticate() -> None:
    store = FakeApiKeyStore()
    expiring = issued(store, timedelta(days=1))
    revoked = issued(store)
    revoked_key = presented_key(revoked)
    assert revoked_key is not None
    asyncio.run(ApiKeys(store, lambda: NOW).revoke(revoked_key.id, BY))
    tomorrow = NOW + timedelta(days=1)
    assert (authenticate(store, expiring, tomorrow), authenticate(store, revoked)) == (None, None)


def test_a_use_is_recorded_at_most_once_a_minute() -> None:
    store = FakeApiKeyStore()
    plaintext = issued(store)
    moments = [NOW, NOW + timedelta(seconds=59), NOW + timedelta(minutes=1)]
    for moment in moments:
        authenticate(store, plaintext, moment)
    assert store.use_writes == [NOW, NOW + timedelta(minutes=1)]
