import asyncio
import time
import uuid
from collections.abc import Awaitable, Callable
from itertools import pairwise
from pathlib import Path

import pytest
from pydantic import SecretStr
from redis.asyncio import Redis
from redis.exceptions import NoPermissionError

from tandemetry.ratelimit.gcra import (
    NANOS_PER_MICRO,
    NANOS_PER_SECOND,
    Decision,
    Quota,
    RateLimiterUnavailableError,
)
from tandemetry.settings import RedisSettings
from tandemetry.storage.redis_rate_limiter import (
    RedisAccessError,
    RedisRateLimiter,
    check_access,
    redis_client,
    tier_prefix,
)
from tests.conftest import RedisServer
from tests.tls_certificates import TlsFiles

pytestmark = pytest.mark.integration

SLOW = Quota(per_minute=1, burst=3)
UNEVEN = Quota(per_minute=7, burst=20)


class Limiters:
    def __init__(self, serve: Redis, admin: Redis, settings: RedisSettings) -> None:
        self.serve = serve
        self.admin = admin
        self._settings = settings
        self._run = uuid.uuid4().hex

    def limiter(
        self, quota: Quota, tier: str = "key", client: Redis | None = None, timeout_s: float = 5
    ) -> RedisRateLimiter:
        prefix = f"{tier_prefix(self._settings, tier)}:{self._run}"
        return RedisRateLimiter(client or self.serve, quota, prefix, timeout_s)

    def key(self, name: str = "k", tier: str = "key") -> str:
        return f"{tier_prefix(self._settings, tier)}:{self._run}:{name}"

    async def advance(self, nanoseconds: int) -> None:
        await self.admin.decrby(self.key(), nanoseconds // NANOS_PER_MICRO)


def run(server: RedisServer, scenario: Callable[[Limiters], Awaitable[None]]) -> None:
    async def body() -> None:
        async with redis_client(server.serve) as serve, redis_client(server.admin) as admin:
            await scenario(Limiters(serve, admin, server.serve))

    asyncio.run(body())


async def spend(limiter: RedisRateLimiter, count: int, key: str = "k") -> list[Decision]:
    return [await limiter.acquire(key) for _ in range(count)]


@pytest.mark.parametrize("quota", [UNEVEN, SLOW, Quota(13, 50), Quota(199, 1), Quota(1, 1)])
def test_exactly_the_burst_passes_at_any_rate(redis_server: RedisServer, quota: Quota) -> None:
    async def scenario(limiters: Limiters) -> None:
        results = await asyncio.gather(
            *(limiters.limiter(quota).acquire("k") for _ in range(quota.burst + 1))
        )
        assert sorted(d.remaining for d in results if d.allowed) == list(range(quota.burst))

    run(redis_server, scenario)


def test_two_limiters_share_one_budget_under_concurrency(redis_server: RedisServer) -> None:
    async def scenario(limiters: Limiters) -> None:
        async with redis_client(redis_server.serve) as other:
            replicas = [limiters.limiter(UNEVEN), limiters.limiter(UNEVEN, client=other)]
            decisions = await asyncio.gather(*(r.acquire("k") for r in replicas * 50))
        assert sum(decision.allowed for decision in decisions) == UNEVEN.burst

    run(redis_server, scenario)


def test_the_stored_time_grows_by_exactly_the_interval(redis_server: RedisServer) -> None:
    async def scenario(limiters: Limiters) -> None:
        stored = []
        for _ in range(UNEVEN.burst):
            await limiters.limiter(UNEVEN).acquire("k")
            stored.append(int(await limiters.admin.get(limiters.key()) or 0))
        steps = {after - before for before, after in pairwise(stored)}
        assert steps == {UNEVEN.interval_ns // NANOS_PER_MICRO}

    run(redis_server, scenario)


def test_waiting_the_retry_after_is_enough_and_refusals_spend_nothing(
    redis_server: RedisServer,
) -> None:
    async def scenario(limiters: Limiters) -> None:
        limiter = limiters.limiter(SLOW)
        *_, refused = await spend(limiter, 30)
        assert not refused.allowed
        assert 0 < refused.retry_after_ns <= SLOW.interval_ns
        await limiters.advance(refused.retry_after_ns - 10 * NANOS_PER_SECOND)
        assert not (await limiter.acquire("k")).allowed
        await limiters.advance(10 * NANOS_PER_SECOND)
        assert [d.allowed for d in await spend(limiter, 2)] == [True, False]

    run(redis_server, scenario)


def test_a_key_expires_when_its_quota_is_full_again(redis_server: RedisServer) -> None:
    async def scenario(limiters: Limiters) -> None:
        decision = await limiters.limiter(SLOW).acquire("k")
        lifetime_ms = await limiters.admin.pttl(limiters.key())
        full_after_ms = decision.reset_after_ns / 1_000_000
        assert full_after_ms - 5_000 < lifetime_ms <= full_after_ms
        quick = limiters.limiter(Quota(per_minute=6000, burst=100))
        await quick.acquire("quick")
        await asyncio.sleep(0.1)
        assert await limiters.admin.get(limiters.key("quick")) is None

    run(redis_server, scenario)


def test_tiers_and_keys_have_their_own_budget(redis_server: RedisServer) -> None:
    async def scenario(limiters: Limiters) -> None:
        await spend(limiters.limiter(SLOW), SLOW.burst)
        assert (await limiters.limiter(SLOW, tier="client").acquire("k")).remaining == 2
        assert (await limiters.limiter(SLOW).acquire("other")).remaining == 2

    run(redis_server, scenario)


def test_a_stored_time_from_a_faster_clock_costs_at_most_one_interval(
    redis_server: RedisServer,
) -> None:
    async def scenario(limiters: Limiters) -> None:
        an_hour_ahead = (time.time_ns() + 3600 * NANOS_PER_SECOND) // NANOS_PER_MICRO
        await limiters.admin.set(limiters.key(), an_hour_ahead)
        decision = await limiters.limiter(UNEVEN).acquire("k")
        assert (decision.allowed, decision.retry_after_ns) == (False, UNEVEN.interval_ns)

    run(redis_server, scenario)


def test_a_restarted_redis_that_lost_the_script_still_decides(redis_server: RedisServer) -> None:
    async def scenario(limiters: Limiters) -> None:
        limiter = limiters.limiter(SLOW)
        await limiter.acquire("k")
        await limiters.admin.script_flush()
        assert (await limiter.acquire("k")).remaining == 1

    run(redis_server, scenario)


def test_a_hung_redis_is_given_up_in_time_and_used_again_later(redis_server: RedisServer) -> None:
    async def scenario(limiters: Limiters) -> None:
        limiter = limiters.limiter(SLOW, timeout_s=0.25)
        await limiter.acquire("k")
        docker = redis_server.container.get_wrapped_container()
        await asyncio.to_thread(docker.pause)
        try:
            started = time.monotonic()
            with pytest.raises(RateLimiterUnavailableError, match="TimeoutError"):
                await limiter.acquire("k")
            assert time.monotonic() - started < 1
        finally:
            await asyncio.to_thread(docker.unpause)
        assert (await limiters.limiter(SLOW).acquire("fresh")).remaining == 2

    run(redis_server, scenario)


def test_serve_may_only_run_the_limiter_on_its_own_keys(redis_server: RedisServer) -> None:
    async def scenario(limiters: Limiters) -> None:
        for command in (
            ("GET", "other"),
            ("SET", "tandemetry:cache", "1"),
            ("DEL", limiters.key()),
            ("KEYS", "*"),
            ("SCRIPT", "FLUSH"),
            ("CONFIG", "GET", "*"),
            ("PUBLISH", "channel", "x"),
        ):
            with pytest.raises(NoPermissionError):
                await limiters.serve.execute_command(*command)  # type: ignore[no-untyped-call]

    run(redis_server, scenario)


def access(settings: RedisSettings) -> None:
    async def check() -> None:
        async with redis_client(settings) as client:
            await check_access(client, settings)

    asyncio.run(check())


def test_access_is_granted_over_verified_tls(redis_server: RedisServer) -> None:
    access(redis_server.tls)


def test_a_private_ca_replaces_the_system_cas(redis_server: RedisServer) -> None:
    async def trusted() -> int:
        async with redis_client(redis_server.tls) as client:
            connection = await client.connection_pool.get_connection()  # type: ignore[no-untyped-call]
            count = len(connection.ssl_context.get().get_ca_certs())
            await client.connection_pool.release(connection)
            return count

    assert asyncio.run(trusted()) == 1


@pytest.mark.parametrize("trusted", ["foreign", "system"])
def test_a_certificate_it_does_not_trust_is_refused_access(
    redis_server: RedisServer, tls_files: TlsFiles, trusted: str
) -> None:
    ca_file: Path | None = tls_files.foreign_ca if trusted == "foreign" else None
    with pytest.raises(RedisAccessError, match="CERTIFICATE_VERIFY_FAILED"):
        access(redis_server.tls.model_copy(update={"ca_file": ca_file}))


@pytest.mark.parametrize(
    "wrong", [{"password": SecretStr("hidden")}, {"password": SecretStr("")}, {"key_prefix": "x"}]
)
def test_wrong_credentials_or_a_foreign_prefix_are_refused_access(
    redis_server: RedisServer, wrong: dict[str, object]
) -> None:
    with pytest.raises(RedisAccessError) as refusal:
        access(redis_server.serve.model_copy(update=wrong))
    assert "hidden" not in str(refusal.value)


def test_an_unreachable_redis_is_unavailable_not_refused(unused_tcp_port: int) -> None:
    with pytest.raises(RateLimiterUnavailableError, match="ConnectionError"):
        access(RedisSettings(host="localhost", port=unused_tcp_port))
