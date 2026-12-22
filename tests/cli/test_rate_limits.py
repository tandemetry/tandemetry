import asyncio
import logging
from pathlib import Path

import pytest
from fastapi import HTTPException, Request, Response
from pydantic import SecretStr

from tandemetry.api.rate_limit import RateLimits
from tandemetry.cli.base import CommandError
from tandemetry.cli.rate_limits import open_rate_limits
from tandemetry.settings import RateLimitSettings, RedisSettings
from tests.conftest import RedisServer
from tests.fakes import FakeMetrics

ONE = RateLimitSettings(client_per_minute=1, key_per_minute=1, burst=1)


def request_from(address: str) -> Request:
    return Request(
        {
            "type": "http",
            "method": "GET",
            "path": "/",
            "headers": [],
            "client": (address, 1),
            "state": {},
        }
    )


async def status(limits: RateLimits, address: str) -> int:
    try:
        await limits.limit_client(request_from(address), Response())
    except HTTPException as refusal:
        return refusal.status_code
    return 200


def statuses_without_redis(
    settings: RateLimitSettings, port: int, metrics: FakeMetrics
) -> list[int]:
    async def answers() -> list[int]:
        redis = RedisSettings(host="localhost", port=port)
        async with open_rate_limits(settings, redis, metrics) as limits:
            return [await status(limits, "203.0.113.5") for _ in range(2)]

    return asyncio.run(answers())


def test_without_redis_at_start_each_process_limits_on_its_own(
    unused_tcp_port: int, caplog: pytest.LogCaptureFixture
) -> None:
    metrics = FakeMetrics()
    with caplog.at_level(logging.WARNING):
        assert statuses_without_redis(ONE, unused_tcp_port, metrics) == [200, 429]
    assert metrics.rate_limit_store_failures == 2
    assert "rate limit store unavailable: ConnectionError" in caplog.text


def test_closed_answers_503_without_redis(unused_tcp_port: int) -> None:
    closed = ONE.model_copy(update={"on_redis_failure": "closed"})
    assert statuses_without_redis(closed, unused_tcp_port, FakeMetrics()) == [503, 503]


@pytest.mark.integration
def test_two_processes_share_the_limit_in_redis(
    redis_server: RedisServer, capsys: pytest.CaptureFixture[str]
) -> None:
    async def answers() -> list[int]:
        first = open_rate_limits(ONE, redis_server.serve, FakeMetrics())
        second = open_rate_limits(ONE, redis_server.serve, FakeMetrics())
        async with first as one, second as two:
            return [await status(limits, "203.0.113.77") for limits in (one, two)]

    assert asyncio.run(answers()) == [200, 429]
    assert "rate limits shared in Redis at" in capsys.readouterr().out


@pytest.mark.integration
def test_a_wrong_password_stops_the_command(redis_server: RedisServer) -> None:
    async def opened() -> None:
        wrong = redis_server.serve.model_copy(update={"password": SecretStr("hidden")})
        async with open_rate_limits(ONE, wrong, FakeMetrics()):
            return

    with pytest.raises(CommandError, match="Redis at") as failure:
        asyncio.run(opened())
    assert "hidden" not in str(failure.value)


def test_an_unusable_ca_file_is_reported_as_the_redis_one(tmp_path: Path) -> None:
    junk = tmp_path / "ca.crt"
    junk.write_text("junk")

    async def opened() -> None:
        redis = RedisSettings(host="redis", secure=True, ca_file=junk)
        async with open_rate_limits(ONE, redis, FakeMetrics()):
            return

    with pytest.raises(CommandError, match="Redis at redis:6379: unusable CA file"):
        asyncio.run(opened())


def test_a_503_says_when_the_store_is_tried_again(unused_tcp_port: int) -> None:
    async def refusal() -> HTTPException:
        closed = ONE.model_copy(update={"on_redis_failure": "closed"})
        redis = RedisSettings(host="localhost", port=unused_tcp_port)
        async with open_rate_limits(closed, redis, FakeMetrics()) as limits:
            with pytest.raises(HTTPException) as raised:
                await limits.limit_client(request_from("203.0.113.5"), Response())
            return raised.value

    assert asyncio.run(refusal()).headers == {"Retry-After": "5"}
