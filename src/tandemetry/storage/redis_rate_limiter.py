import asyncio
import ssl
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from redis.asyncio import BlockingConnectionPool, Redis, SSLConnection
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import (
    AuthenticationError,
    AuthorizationError,
    NoPermissionError,
    ReadOnlyError,
    RedisError,
)

from tandemetry.ratelimit.gcra import (
    NANOS_PER_MICRO,
    Decision,
    Quota,
    RateLimiterUnavailableError,
)
from tandemetry.settings import RedisSettings
from tandemetry.tls import verifying_context

MAX_CONNECTIONS = 16
PROBE_TIMEOUT_S = 5.0
KEY_SPACE = "ratelimit"
PROBE = "probe"
REFUSED_ACCESS = (
    AuthenticationError,
    AuthorizationError,
    NoPermissionError,
    ssl.SSLCertVerificationError,
)
GCRA_SCRIPT = """
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000000 + tonumber(clock[2])
local interval = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local stored = tonumber(redis.call('GET', KEYS[1]) or now)
local arrival = math.min(math.max(stored, now), now + window)
local next_arrival = arrival + interval
local allowed_from = next_arrival - window
if now < allowed_from then
  return {0, 0, arrival - now, allowed_from - now}
end
local lifetime_ms = math.ceil((next_arrival - now) / 1000)
redis.call('SET', KEYS[1], string.format('%.0f', next_arrival), 'PX', lifetime_ms)
return {1, math.floor((now - allowed_from) / interval), next_arrival - now, 0}
"""


class RedisAccessError(Exception):
    """Redis refused this client, or its identity cannot be verified."""


class VerifiedTlsConnection(SSLConnection):
    """A TLS connection that trusts exactly the CAs of the given context."""

    def __init__(self, *, context: ssl.SSLContext, **options: Any) -> None:  # noqa: ANN401
        super().__init__(**options)
        self.ssl_context.context = context


class RedisRateLimiter:
    """GCRA in whole microseconds of the Redis clock, one atomic script call per request."""

    def __init__(self, client: Redis, quota: Quota, key_prefix: str, timeout_s: float) -> None:
        self._quota = quota
        self._key_prefix = key_prefix
        self._timeout_s = timeout_s
        self._script = client.register_script(GCRA_SCRIPT)

    @property
    def quota(self) -> Quota:
        return self._quota

    async def acquire(self, key: str) -> Decision:
        try:
            async with asyncio.timeout(self._timeout_s):
                allowed, remaining, reset_after, retry_after = await self._script(
                    keys=[f"{self._key_prefix}:{key}"],
                    args=[
                        self._quota.interval_ns // NANOS_PER_MICRO,
                        self._quota.window_ns // NANOS_PER_MICRO,
                    ],
                )
        except (RedisError, OSError) as error:
            raise RateLimiterUnavailableError(f"{type(error).__name__}: {error}") from error
        return Decision(
            allowed=bool(allowed),
            remaining=remaining,
            reset_after_ns=reset_after * NANOS_PER_MICRO,
            retry_after_ns=retry_after * NANOS_PER_MICRO,
        )


def trusted_context(ca_file: Path | None) -> ssl.SSLContext:
    try:
        return verifying_context(ca_file)
    except OSError as error:
        raise RedisAccessError(f"unusable CA file: {error}") from error


def tier_prefix(settings: RedisSettings, tier: str) -> str:
    """Where the keys of one rate-limit tier of this installation live."""
    return f"{settings.key_prefix}:{KEY_SPACE}:{tier}"


def causes(error: BaseException | None) -> Iterator[BaseException]:
    while error is not None:
        yield error
        error = error.__cause__ or error.__context__


async def check_access(client: Redis, settings: RedisSettings) -> None:
    """Spend one probe request, telling a refused client from an unreachable Redis."""
    probe = RedisRateLimiter(
        client,
        Quota(per_minute=60, burst=1),
        tier_prefix(settings, PROBE),
        PROBE_TIMEOUT_S,
    )
    try:
        await probe.acquire(PROBE)
    except RateLimiterUnavailableError as error:
        for cause in causes(error):
            if isinstance(cause, REFUSED_ACCESS):
                raise RedisAccessError(str(cause)) from error
        raise


@asynccontextmanager
async def redis_client(settings: RedisSettings) -> AsyncIterator[Redis]:
    """A pooled client of the configured Redis that connects on first use, closed on exit."""
    options: dict[str, Any] = (
        {
            "connection_class": VerifiedTlsConnection,
            "context": trusted_context(settings.ca_file),
        }
        if settings.secure
        else {}
    )
    pool = BlockingConnectionPool(
        host=settings.host,
        port=settings.port,
        username=settings.username or None,
        password=settings.password.get_secret_value() or None,
        max_connections=MAX_CONNECTIONS,
        retry=Retry(NoBackoff(), 1),
        retry_on_error=[ReadOnlyError],
        driver_info=None,
        **options,
    )
    client = Redis.from_pool(pool)
    try:
        yield client
    finally:
        await client.aclose()
