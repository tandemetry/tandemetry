from enum import StrEnum
from ipaddress import IPv6Address, ip_address, ip_network
from typing import Protocol

from fastapi import HTTPException, Request, Response, status

from tandemetry.api.observability import PRINCIPAL, route_template
from tandemetry.ratelimit.gcra import (
    NANOS_PER_SECOND,
    Decision,
    Quota,
    RateLimiter,
    RateLimiterUnavailableError,
)

UNKNOWN_CLIENT = "unknown"
IPV6_CLIENT_PREFIX = 64


class Tier(StrEnum):
    CLIENT = "client"
    KEY = "key"


class RateLimitMetrics(Protocol):
    def http_rate_limited(self, route: str, tier: str) -> None:
        """Count one request refused with 429 by a rate-limit tier."""

    def rate_limit_store_failed(self) -> None:
        """Count one rate-limit decision the shared store did not make."""


def client_key(request: Request) -> str:
    """The client's address as a rate-limit key: IPv6 by its /64 network, IPv4-mapped as IPv4."""
    if request.client is None:
        return UNKNOWN_CLIENT
    try:
        address = ip_address(request.client.host)
    except ValueError:
        return UNKNOWN_CLIENT
    if not isinstance(address, IPv6Address):
        return str(address)
    if address.ipv4_mapped is not None:
        return str(address.ipv4_mapped)
    return str(ip_network((address, IPV6_CLIENT_PREFIX), strict=False))


class RateLimits:
    """The API's rate limits: per client address before authentication, per key after it."""

    def __init__(
        self,
        metrics: RateLimitMetrics,
        per_client: RateLimiter | None,
        per_key: RateLimiter | None,
    ) -> None:
        self._metrics = metrics
        self._per_client = per_client
        self._per_key = per_key

    async def limit_client(self, request: Request, response: Response) -> None:
        """Spend one request of the client address's quota, or refuse with 429."""
        await self._limit(Tier.CLIENT, self._per_client, client_key(request), request, response)

    async def limit_key(self, request: Request, response: Response) -> None:
        """Spend one request of the authenticated key's quota, or refuse with 429."""
        principal: str = request.scope["state"][PRINCIPAL]
        await self._limit(Tier.KEY, self._per_key, principal, request, response)

    async def _limit(
        self,
        tier: Tier,
        limiter: RateLimiter | None,
        key: str,
        request: Request,
        response: Response,
    ) -> None:
        if limiter is None:
            return
        try:
            decision = await limiter.acquire(key)
        except RateLimiterUnavailableError as error:
            raise HTTPException(
                status.HTTP_503_SERVICE_UNAVAILABLE,
                headers={"Retry-After": str(max(1, whole_seconds(error.retry_after_ns)))},
            ) from error
        headers = rate_limit_headers(tier, limiter.quota, decision)
        if not decision.allowed:
            self._metrics.http_rate_limited(route_template(request.scope), tier)
            retry_after = max(1, whole_seconds(decision.retry_after_ns))
            raise HTTPException(
                status.HTTP_429_TOO_MANY_REQUESTS,
                headers=headers | {"Retry-After": str(retry_after)},
            )
        for name, value in headers.items():
            response.headers.append(name, value)


def rate_limit_headers(tier: Tier, quota: Quota, decision: Decision) -> dict[str, str]:
    """The `RateLimit-Policy` and `RateLimit` fields of the IETF draft for one tier."""
    return {
        "RateLimit-Policy": f'"{tier}";q={quota.burst};w={whole_seconds(quota.window_ns)}',
        "RateLimit": f'"{tier}";r={decision.remaining};t={whole_seconds(decision.reset_after_ns)}',
    }


def whole_seconds(nanoseconds: int) -> int:
    """`nanoseconds` in seconds rounded up, so waiting that long is always enough."""
    return -(-nanoseconds // NANOS_PER_SECOND)
