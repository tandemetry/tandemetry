import asyncio
from collections.abc import Callable

import httpx
import pytest
from pydantic import HttpUrl, Secret

from tandemetry.reports.slack import (
    DeliveryUnconfirmedError,
    MessageRefusedError,
    SlackMessage,
)
from tandemetry.reports.slack_webhook import SlackWebhook, slack_webhook

URL = "https://hooks.slack.test/services/T0/B0/hidden"
MESSAGE = SlackMessage(text="hello", blocks=())


class Endpoint:
    def __init__(self, answer: Callable[[httpx.Request], httpx.Response]) -> None:
        self._answer = answer
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return self._answer(request)


def send(endpoint: Endpoint) -> None:
    async def post() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(endpoint)) as http:
            await SlackWebhook(http, Secret(HttpUrl(URL))).send(MESSAGE)

    asyncio.run(post())


def raising(error: type[httpx.RequestError]) -> Endpoint:
    def fail(request: httpx.Request) -> httpx.Response:
        raise error(f"failed on {request.url}", request=request)

    return Endpoint(fail)


def test_the_message_is_posted_once_as_json() -> None:
    endpoint = Endpoint(lambda request: httpx.Response(200, text="ok"))
    send(endpoint)
    (request,) = endpoint.requests
    assert (request.method, str(request.url)) == ("POST", URL)
    assert request.headers["content-type"] == "application/json"
    assert request.content == b'{"text":"hello","blocks":[]}'


@pytest.mark.parametrize(
    ("status", "body", "message"),
    [
        (404, "no_service", "HTTP 404 no_service"),
        (429, "", "HTTP 429"),
        (400, f"<html>{URL}</html>", "HTTP 400"),
        (302, "", "HTTP 302"),
    ],
)
def test_a_refused_message_was_not_posted_and_is_not_repeated(
    status: int, body: str, message: str
) -> None:
    endpoint = Endpoint(
        lambda request: httpx.Response(status, text=body, headers={"location": "https://x.test/"})
    )
    with pytest.raises(MessageRefusedError) as failure:
        send(endpoint)
    assert str(failure.value) == message
    assert len(endpoint.requests) == 1


@pytest.mark.parametrize("error", [httpx.ConnectError, httpx.ConnectTimeout, httpx.ProxyError])
def test_a_connection_that_never_opened_posted_nothing(error: type[httpx.RequestError]) -> None:
    with pytest.raises(MessageRefusedError) as failure:
        send(raising(error))
    assert str(failure.value) == error.__name__


@pytest.mark.parametrize(
    "error", [httpx.ReadTimeout, httpx.WriteTimeout, httpx.ReadError, httpx.RemoteProtocolError]
)
def test_a_connection_lost_midway_leaves_the_delivery_unconfirmed(
    error: type[httpx.RequestError],
) -> None:
    endpoint = raising(error)
    with pytest.raises(DeliveryUnconfirmedError) as failure:
        send(endpoint)
    assert str(failure.value) == error.__name__
    assert failure.value.__suppress_context__
    assert len(endpoint.requests) == 1


def test_a_server_error_leaves_the_delivery_unconfirmed() -> None:
    with pytest.raises(DeliveryUnconfirmedError, match=r"^HTTP 503$"):
        send(Endpoint(lambda request: httpx.Response(503, text=URL)))


def test_a_success_that_is_not_slacks_leaves_the_delivery_unconfirmed() -> None:
    with pytest.raises(DeliveryUnconfirmedError, match=r"^HTTP 200 without Slack's 'ok'$"):
        send(Endpoint(lambda request: httpx.Response(200, text="<html>login</html>")))


def test_an_unreachable_webhook_is_refused_by_the_real_client() -> None:
    async def post() -> None:
        async with slack_webhook(Secret(HttpUrl("http://127.0.0.1:9/hidden")), 1.0) as webhook:
            await webhook.send(MESSAGE)

    with pytest.raises(MessageRefusedError) as failure:
        asyncio.run(post())
    assert "hidden" not in str(failure.value)
