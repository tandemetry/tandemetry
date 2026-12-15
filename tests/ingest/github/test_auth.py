import asyncio
from datetime import datetime, timedelta

import httpx
import jwt

from tandemetry.ingest.github.auth import AppTokenProvider
from tandemetry.ingest.github.transport import GitHubTransport
from tests.fakes import FakeMetrics
from tests.ingest.github.support import APP_KEY, APP_PEM, NOW

CLIENT_ID = "Iv1.8a61f9b3a7aba766"


class Clock:
    def __init__(self) -> None:
        self.now = NOW

    def __call__(self) -> datetime:
        return self.now


class TokenEndpoint:
    def __init__(self) -> None:
        self.issued = 0
        self.authorizations: list[str] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.issued += 1
        self.authorizations.append(request.headers["Authorization"])
        return httpx.Response(
            201, json={"token": f"ghs_{self.issued}", "expires_at": "2026-11-21T13:00:00Z"}
        )


def tokens_at(clock: Clock, endpoint: TokenEndpoint, moments: list[timedelta]) -> list[str]:
    async def run() -> list[str]:
        async with httpx.AsyncClient(
            base_url="https://api.github.test", transport=httpx.MockTransport(endpoint)
        ) as http:
            provider = AppTokenProvider(
                CLIENT_ID, APP_PEM, GitHubTransport(http, FakeMetrics(), clock), clock
            )
            issued = []
            for moment in moments:
                clock.now = NOW + moment
                issued.append(await provider.token(1))
            return issued

    return asyncio.run(run())


def test_app_jwt_is_signed_by_the_app_key_and_backdated() -> None:
    clock = Clock()
    endpoint = TokenEndpoint()
    tokens_at(clock, endpoint, [timedelta(0)])
    claims = jwt.decode(
        endpoint.authorizations[0].removeprefix("Bearer "),
        APP_KEY.public_key(),
        algorithms=["RS256"],
        options={"verify_exp": False, "verify_iat": False},
    )
    assert claims == {
        "iss": CLIENT_ID,
        "iat": int((NOW - timedelta(seconds=60)).timestamp()),
        "exp": int((NOW + timedelta(minutes=9)).timestamp()),
    }


def test_installation_token_is_cached_until_close_to_expiry() -> None:
    endpoint = TokenEndpoint()
    issued = tokens_at(
        Clock(), endpoint, [timedelta(0), timedelta(minutes=54), timedelta(minutes=56)]
    )
    assert issued == ["ghs_1", "ghs_1", "ghs_2"]
