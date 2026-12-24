import asyncio
from datetime import datetime, timedelta

import httpx
import jwt
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec
from pydantic import SecretStr

from tandemetry.ingest.github.auth import AppTokenProvider, InvalidAppKeyError, app_private_key
from tandemetry.ingest.github.ports import GitHubApiError
from tandemetry.ingest.github.rest import GitHubApp
from tandemetry.ingest.github.transport import GitHubTransport
from tests.fakes import FakeMetrics
from tests.ingest.github.support import APP_KEY, APP_PEM, NOW

CLIENT_ID = "Iv1.8a61f9b3a7aba766"
PLAIN = serialization.NoEncryption()
EC_PEM = (
    ec.generate_private_key(ec.SECP256R1())
    .private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, PLAIN)
    .decode()
)
ENCRYPTED_PEM = APP_KEY.private_bytes(
    serialization.Encoding.PEM,
    serialization.PrivateFormat.PKCS8,
    serialization.BestAvailableEncryption(b"passphrase"),
).decode()
PUBLIC_PEM = (
    APP_KEY.public_key()
    .public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo)
    .decode()
)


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
                CLIENT_ID, APP_KEY, GitHubTransport(http, FakeMetrics(), clock), clock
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


@pytest.mark.parametrize(
    "layout",
    [serialization.PrivateFormat.TraditionalOpenSSL, serialization.PrivateFormat.PKCS8],
)
def test_app_private_key_reads_an_unencrypted_rsa_pem(
    layout: serialization.PrivateFormat,
) -> None:
    pem = APP_KEY.private_bytes(serialization.Encoding.PEM, layout, PLAIN).decode()
    key = app_private_key(SecretStr(pem))
    assert key.private_numbers() == APP_KEY.private_numbers()


@pytest.mark.parametrize(
    ("pem", "reason"),
    [
        ("local", "not a PEM private key"),
        (APP_PEM.get_secret_value().replace("\n", "\\n"), "not a PEM private key"),
        (PUBLIC_PEM, "not a PEM private key"),
        (ENCRYPTED_PEM, "encrypted with a password"),
        (EC_PEM, "not an RSA key"),
    ],
)
def test_app_private_key_rejects_what_cannot_sign_app_tokens(pem: str, reason: str) -> None:
    with pytest.raises(InvalidAppKeyError) as raised:
        app_private_key(SecretStr(pem))
    assert str(raised.value) == reason
    assert raised.value.__context__ is None or raised.value.__suppress_context__


def app_answered_with(response: httpx.Response) -> tuple[GitHubApp, httpx.Request]:
    requests: list[httpx.Request] = []

    def answer(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return response

    async def run() -> GitHubApp:
        async with httpx.AsyncClient(
            base_url="https://api.github.test", transport=httpx.MockTransport(answer)
        ) as http:
            transport = GitHubTransport(http, FakeMetrics())
            return await AppTokenProvider(CLIENT_ID, APP_KEY, transport).app()

    return asyncio.run(run()), requests[0]


def test_the_app_is_asked_for_with_the_app_jwt() -> None:
    app, request = app_answered_with(
        httpx.Response(200, json={"id": 1, "name": "Tandemetry", "slug": "tandemetry"})
    )
    assert (app.name, app.slug) == ("Tandemetry", "tandemetry")
    assert (request.method, request.url.path) == ("GET", "/app")
    claims = jwt.decode(
        request.headers["Authorization"].removeprefix("Bearer "),
        APP_KEY.public_key(),
        algorithms=["RS256"],
    )
    assert claims["iss"] == CLIENT_ID


@pytest.mark.parametrize(
    ("response", "message"),
    [
        (httpx.Response(401, json={}), "GET /app: HTTP 401"),
        (httpx.Response(404, json={}), "GET /app: HTTP 404"),
        (httpx.Response(200, text="<html>"), "GET /app: unexpected response"),
    ],
)
def test_an_app_that_cannot_be_read_is_an_api_error(response: httpx.Response, message: str) -> None:
    with pytest.raises(GitHubApiError, match=message):
        app_answered_with(response)
