from typing import Annotated

from aiokafka.errors import KafkaError
from fastapi import APIRouter, Depends, Header, Request, Response, status
from opentelemetry.trace import SpanKind, StatusCode, Tracer

from tandemetry.api.observability import authenticated_as, marked_replayed
from tandemetry.ingest.github.ports import InvalidWebhookError
from tandemetry.ingest.github.receiver import InvalidSignatureError, Receipt, WebhookReceiver
from tandemetry.observability.tracing import redacted_span

GITHUB_WEBHOOK_PRINCIPAL = "github-webhook"
WEBHOOK_ROUTE = "/webhooks/github"
RECEIPT_STATUS = {
    Receipt.ACCEPTED: status.HTTP_202_ACCEPTED,
    Receipt.IGNORED: status.HTTP_204_NO_CONTENT,
    Receipt.REPLAYED: status.HTTP_202_ACCEPTED,
}


def get_receiver(request: Request) -> WebhookReceiver:
    receiver: WebhookReceiver = request.app.state.receiver
    return receiver


async def read_body(request: Request, limit: int) -> bytes | None:
    """The request body, or `None` once it is known to exceed `limit` bytes."""
    declared = request.headers.get("content-length", "")
    if declared.isdigit() and int(declared) > limit:
        return None
    body = bytearray()
    async for chunk in request.stream():
        body += chunk
        if len(body) > limit:
            return None
    return bytes(body)


async def answer_delivery(
    request: Request,
    receiver: WebhookReceiver,
    max_body_bytes: int,
    event: str,
    delivery_id: str,
    signature: str | None,
) -> int:
    """The HTTP status answering one delivery; marks the request authenticated once signed."""
    body = await read_body(request, max_body_bytes)
    if body is None:
        return status.HTTP_413_CONTENT_TOO_LARGE
    try:
        receipt = await receiver.receive(event, delivery_id, signature, body)
    except InvalidSignatureError:
        return status.HTTP_401_UNAUTHORIZED
    except InvalidWebhookError:
        answer = status.HTTP_400_BAD_REQUEST
    except KafkaError:
        answer = status.HTTP_503_SERVICE_UNAVAILABLE
    else:
        answer = RECEIPT_STATUS[receipt]
        if receipt is Receipt.REPLAYED:
            marked_replayed(request)
    authenticated_as(request, GITHUB_WEBHOOK_PRINCIPAL)
    return answer


def webhook_router(max_body_bytes: int, tracer: Tracer) -> APIRouter:
    """The GitHub webhook intake, refusing bodies over `max_body_bytes`, one trace per delivery."""
    router = APIRouter()

    @router.post(WEBHOOK_ROUTE, include_in_schema=False)
    async def github_webhook(
        request: Request,
        receiver: Annotated[WebhookReceiver, Depends(get_receiver)],
        x_github_event: Annotated[str, Header()] = "",
        x_github_delivery: Annotated[str, Header()] = "",
        x_hub_signature_256: Annotated[str | None, Header()] = None,
    ) -> Response:
        with redacted_span(
            tracer,
            f"POST {WEBHOOK_ROUTE}",
            kind=SpanKind.SERVER,
            attributes={
                "http.request.method": "POST",
                "http.route": WEBHOOK_ROUTE,
                "github.event": x_github_event,
                "github.delivery": x_github_delivery,
            },
        ) as span:
            answer = await answer_delivery(
                request,
                receiver,
                max_body_bytes,
                x_github_event,
                x_github_delivery,
                x_hub_signature_256,
            )
            span.set_attribute("http.response.status_code", answer)
            if answer >= status.HTTP_500_INTERNAL_SERVER_ERROR:
                span.set_status(StatusCode.ERROR)
        return Response(status_code=answer)

    return router
