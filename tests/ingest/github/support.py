from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from pydantic import SecretStr

from tandemetry.ingest.github.raw import RawWebhook
from tandemetry.ingest.github.retry import RetryPolicy

NOW = datetime(2026, 11, 21, 12, 0, tzinfo=UTC)
RETRY = RetryPolicy(initial_s=1.0, max_s=4.0, rate_limit_max_wait_s=600.0, batch_deadline_s=900.0)
APP_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
APP_PEM = SecretStr(
    APP_KEY.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode()
)

Payload = dict[str, Any]
RawFactory = Callable[[str, Payload], RawWebhook]
