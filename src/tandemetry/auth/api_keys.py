import hashlib
import hmac
import re
import secrets
import string
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Protocol

from tandemetry.clock import Clock

KEY_PREFIX = "tdm"
ID_ALPHABET = string.ascii_lowercase + string.digits
SECRET_ALPHABET = string.ascii_letters + string.digits
ID_LENGTH = 8
MAX_NAME_LENGTH = 200
MAX_ACTOR_LENGTH = 200
MAX_REASON_LENGTH = 500
SECRET_LENGTH = 32
ID_PATTERN = re.compile(rf"[{ID_ALPHABET}]{{{ID_LENGTH}}}")
KEY_PATTERN = re.compile(
    rf"{KEY_PREFIX}_(?P<id>[{ID_ALPHABET}]{{{ID_LENGTH}}})_(?P<secret>[{SECRET_ALPHABET}]{{{SECRET_LENGTH}}})"
)

USE_RECORDING_INTERVAL = timedelta(minutes=1)

RandomText = Callable[[str, int], str]


class Scope(StrEnum):
    METRICS_READ = "metrics:read"


class KeyStatus(StrEnum):
    ACTIVE = "active"
    EXPIRED = "expired"
    REVOKED = "revoked"


class Revocation(StrEnum):
    REVOKED = "revoked"
    ALREADY_REVOKED = "already revoked"
    UNKNOWN = "unknown"


class KeyAction(StrEnum):
    CREATE = "create"
    REVOKE = "revoke"


KEY_CREATED = "created"


@dataclass(frozen=True)
class Authorship:
    actor: str
    reason: str | None = None


@dataclass(frozen=True)
class ApiKey:
    id: str
    name: str
    scopes: frozenset[Scope]
    created_at: datetime
    expires_at: datetime
    revoked_at: datetime | None = None
    last_used_at: datetime | None = None

    def status(self, now: datetime) -> KeyStatus:
        """Whether the key works at `now`; revocation outranks expiry."""
        if self.revoked_at is not None:
            return KeyStatus.REVOKED
        if self.expires_at <= now:
            return KeyStatus.EXPIRED
        return KeyStatus.ACTIVE


@dataclass(frozen=True)
class IssuedKey:
    key: ApiKey
    plaintext: str


@dataclass(frozen=True)
class StoredKey:
    key: ApiKey
    digest: bytes


@dataclass(frozen=True)
class KeyChange:
    at: datetime
    action: str
    outcome: str
    key_id: str
    name: str | None
    scopes: frozenset[str]
    expires_at: datetime | None
    authorship: Authorship
    database_user: str


@dataclass(frozen=True)
class PresentedKey:
    id: str
    secret: str


def random_text(alphabet: str, length: int) -> str:
    """Cryptographically random text of `length` characters from `alphabet`."""
    return "".join(secrets.choice(alphabet) for _ in range(length))


def secret_digest(secret: str) -> bytes:
    """The SHA-256 digest stored in place of a key's secret."""
    return hashlib.sha256(secret.encode()).digest()


def presented_key(text: str) -> PresentedKey | None:
    """The id and secret of a key in its `tdm_<id>_<secret>` form; `None` for anything else."""
    match = KEY_PATTERN.fullmatch(text)
    if match is None:
        return None
    return PresentedKey(match["id"], match["secret"])


def contains_key(text: str) -> bool:
    """Whether a whole key, secret included, stands anywhere in `text`."""
    return KEY_PATTERN.search(text) is not None


class KeyStoreUnavailableError(Exception):
    """The key store could not be read or written."""


class ApiKeyStore(Protocol):
    async def add(self, key: ApiKey, digest: bytes, authorship: Authorship) -> None:
        """Store a new key with the digest of its secret, and who created it, both or neither."""

    async def all(self) -> Sequence[ApiKey]:
        """Every key, revoked and expired ones included, oldest first."""

    async def revoke(self, key_id: str, at: datetime, authorship: Authorship) -> Revocation:
        """Mark a key revoked at `at`, keeping the first time, and record every attempt."""

    async def history(self) -> Sequence[KeyChange]:
        """Every recorded creation and revocation attempt, oldest first."""

    async def find(self, key_id: str) -> StoredKey | None:
        """The key with `key_id` and its digest, or `None`."""

    async def record_use(self, key_id: str, at: datetime, interval: timedelta) -> None:
        """Set the key's last use to `at` unless one within `interval` before it is recorded."""


class ApiKeys:
    """Issues, checks, lists and revokes API keys; a key's plaintext exists only when issued."""

    def __init__(self, store: ApiKeyStore, clock: Clock, random: RandomText = random_text) -> None:
        self._store = store
        self._clock = clock
        self._random = random

    async def issue(
        self, name: str, scopes: frozenset[Scope], lifetime: timedelta, authorship: Authorship
    ) -> IssuedKey:
        """A new key valid for `lifetime`, stored as a digest."""
        key_id = self._random(ID_ALPHABET, ID_LENGTH)
        secret = self._random(SECRET_ALPHABET, SECRET_LENGTH)
        now = self._clock()
        key = ApiKey(key_id, name, scopes, now, now + lifetime)
        await self._store.add(key, secret_digest(secret), authorship)
        return IssuedKey(key, f"{KEY_PREFIX}_{key_id}_{secret}")

    async def all(self) -> Sequence[ApiKey]:
        """Every key, oldest first."""
        return await self._store.all()

    async def revoke(self, key_id: str, authorship: Authorship) -> Revocation:
        """Revoke a key now."""
        return await self._store.revoke(key_id, self._clock(), authorship)

    async def history(self) -> Sequence[KeyChange]:
        """Every recorded creation and revocation attempt, oldest first."""
        return await self._store.history()

    async def authenticate(self, text: str) -> ApiKey | None:
        """The active key `text` presents, its use recorded; `None` for any other text."""
        presented = presented_key(text)
        if presented is None:
            return None
        stored = await self._store.find(presented.id)
        if stored is None or not hmac.compare_digest(
            stored.digest, secret_digest(presented.secret)
        ):
            return None
        now = self._clock()
        if stored.key.status(now) is not KeyStatus.ACTIVE:
            return None
        last_used_at = stored.key.last_used_at
        if last_used_at is None or now - last_used_at >= USE_RECORDING_INTERVAL:
            await self._store.record_use(stored.key.id, now, USE_RECORDING_INTERVAL)
        return stored.key
