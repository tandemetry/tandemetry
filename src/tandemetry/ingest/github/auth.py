from datetime import datetime, timedelta

import jwt
from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPrivateKey
from cryptography.hazmat.primitives.serialization import load_pem_private_key
from pydantic import SecretStr, ValidationError

from tandemetry.clock import Clock, utc_now
from tandemetry.ingest.github.ports import GitHubApiError
from tandemetry.ingest.github.rest import GitHubApp, InstallationToken
from tandemetry.ingest.github.transport import GitHubTransport

JWT_BACKDATE = timedelta(seconds=60)
JWT_LIFETIME = timedelta(minutes=9)
TOKEN_REFRESH_MARGIN = timedelta(minutes=5)


class InvalidAppKeyError(Exception):
    """A GitHub App private key that cannot sign App tokens."""


def app_private_key(pem: SecretStr) -> RSAPrivateKey:
    """The App's RSA private key from its unencrypted PEM text."""
    try:
        key = load_pem_private_key(pem.get_secret_value().encode(), password=None)
    except TypeError:
        raise InvalidAppKeyError("encrypted with a password") from None
    except (ValueError, UnsupportedAlgorithm):
        raise InvalidAppKeyError("not a PEM private key") from None
    if not isinstance(key, RSAPrivateKey):
        raise InvalidAppKeyError("not an RSA key")
    return key


class AppTokenProvider:
    """Identity and installation access tokens of a GitHub App, tokens cached until near expiry."""

    def __init__(
        self,
        client_id: str,
        private_key: RSAPrivateKey,
        transport: GitHubTransport,
        clock: Clock = utc_now,
    ) -> None:
        self._client_id = client_id
        self._private_key = private_key
        self._transport = transport
        self._clock = clock
        self._tokens: dict[int, InstallationToken] = {}

    async def token(self, installation_id: int) -> str:
        cached = self._tokens.get(installation_id)
        if cached is not None and cached.expires_at - TOKEN_REFRESH_MARGIN > self._clock():
            return cached.token
        response = await self._transport.send(
            "POST", f"/app/installations/{installation_id}/access_tokens", self._app_jwt()
        )
        try:
            fresh = InstallationToken.model_validate_json(response.content)
        except ValidationError:
            raise GitHubApiError("unexpected installation token response") from None
        self._tokens[installation_id] = fresh
        return fresh.token

    async def app(self) -> GitHubApp:
        """The App GitHub recognises by the client id and private key."""
        response = await self._transport.send("GET", "/app", self._app_jwt())
        try:
            return GitHubApp.model_validate_json(response.content)
        except ValidationError:
            raise GitHubApiError("GET /app: unexpected response") from None

    def _app_jwt(self) -> str:
        now = self._clock()
        return jwt.encode(
            {
                "iat": _epoch(now - JWT_BACKDATE),
                "exp": _epoch(now + JWT_LIFETIME),
                "iss": self._client_id,
            },
            self._private_key,
            algorithm="RS256",
        )


def _epoch(moment: datetime) -> int:
    return int(moment.timestamp())
