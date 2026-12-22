import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
from pydantic import HttpUrl, Secret

from tandemetry.reports.slack import (
    DeliveryUnconfirmedError,
    MessageRefusedError,
    SlackMessage,
)

ACCEPTED = "ok"
SLACK_ERROR_CODE = re.compile(r"[a-z_]{1,64}")
NEVER_SENT = (
    httpx.ConnectError,
    httpx.ConnectTimeout,
    httpx.LocalProtocolError,
    httpx.PoolTimeout,
    httpx.ProxyError,
    httpx.UnsupportedProtocol,
)


class SlackWebhook:
    """Posts messages to a Slack incoming webhook, once each, without naming its URL in errors."""

    def __init__(self, http: httpx.AsyncClient, url: Secret[HttpUrl]) -> None:
        self._http = http
        self._url = url

    async def send(self, message: SlackMessage) -> None:
        try:
            response = await self._http.post(
                str(self._url.get_secret_value()), json=message.model_dump(mode="json")
            )
        except NEVER_SENT as error:
            raise MessageRefusedError(type(error).__name__) from None
        except httpx.RequestError as error:
            raise DeliveryUnconfirmedError(type(error).__name__) from None
        failure, code = f"HTTP {response.status_code}", response.text.strip()
        if response.is_success:
            if code != ACCEPTED:
                raise DeliveryUnconfirmedError(f"{failure} without Slack's {ACCEPTED!r}")
            return
        if response.is_server_error:
            raise DeliveryUnconfirmedError(failure)
        raise MessageRefusedError(
            f"{failure} {code}" if SLACK_ERROR_CODE.fullmatch(code) else failure
        )


@asynccontextmanager
async def slack_webhook(url: Secret[HttpUrl], timeout_s: float) -> AsyncIterator[SlackWebhook]:
    """A sender to the webhook at `url` that follows no redirects, open for the block."""
    async with httpx.AsyncClient(timeout=timeout_s, follow_redirects=False) as http:
        yield SlackWebhook(http, url)
