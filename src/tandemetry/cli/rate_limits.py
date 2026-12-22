from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager

from tandemetry.api.rate_limit import RateLimitMetrics, RateLimits, Tier
from tandemetry.cli.base import CommandError
from tandemetry.ratelimit.fallback import FallbackRateLimiter, StoreOutage
from tandemetry.ratelimit.gcra import (
    NANOS_PER_SECOND,
    InMemoryRateLimiter,
    Quota,
    RateLimiter,
    RateLimiterUnavailableError,
)
from tandemetry.settings import RateLimitSettings, RedisSettings
from tandemetry.storage.redis_rate_limiter import (
    RedisAccessError,
    RedisRateLimiter,
    check_access,
    redis_client,
    tier_prefix,
)

LimiterFactory = Callable[[Tier, Quota], RateLimiter]
RateLimitsFactory = Callable[
    [RateLimitSettings, RedisSettings, RateLimitMetrics], AbstractAsyncContextManager[RateLimits]
]


def both_tiers(
    settings: RateLimitSettings, metrics: RateLimitMetrics, limiter: LimiterFactory
) -> RateLimits:
    """Both API rate-limit tiers; a tier at 0 per minute is off."""

    def tier_limiter(tier: Tier, per_minute: int) -> RateLimiter | None:
        if per_minute == 0:
            print(f"rate limit per {tier} off")
            return None
        return limiter(tier, Quota(per_minute, settings.burst))

    return RateLimits(
        metrics,
        tier_limiter(Tier.CLIENT, settings.client_per_minute),
        tier_limiter(Tier.KEY, settings.key_per_minute),
    )


@asynccontextmanager
async def open_rate_limits(
    settings: RateLimitSettings, redis: RedisSettings, metrics: RateLimitMetrics
) -> AsyncIterator[RateLimits]:
    """The API rate limits, shared in Redis when a host is configured, else in this process."""

    def in_memory(tier: Tier, quota: Quota) -> RateLimiter:
        return InMemoryRateLimiter(quota, settings.max_tracked_keys)

    if not redis.host:
        yield both_tiers(settings, metrics, in_memory)
        return

    address = f"Redis at {redis.host}:{redis.port}"
    outage = StoreOutage(round(redis.retry_interval_s * NANOS_PER_SECOND))
    try:
        async with redis_client(redis) as client:
            try:
                await check_access(client, redis)
                print(f"rate limits shared in {address}")
            except RateLimiterUnavailableError as error:
                outage.failed(error)

            def shared(tier: Tier, quota: Quota) -> RateLimiter:
                return FallbackRateLimiter(
                    RedisRateLimiter(client, quota, tier_prefix(redis, tier), redis.timeout_s),
                    in_memory(tier, quota) if settings.on_redis_failure == "local" else None,
                    outage,
                    metrics.rate_limit_store_failed,
                )

            yield both_tiers(settings, metrics, shared)
    except RedisAccessError as error:
        raise CommandError(f"{address}: {error}") from error
