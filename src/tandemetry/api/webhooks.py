from typing import Annotated

from aiokafka.errors import KafkaError
from fastapi import APIRouter, Depends, Header, Request, Response, status

from tandemetry.api.observability import authenticated_as
from tandemetry.ingest.github.ports import InvalidWebhookError
from tandemetry.ingest.github.receiver import InvalidSignatureError, Receipt, WebhookReceiver

GITHUB_WEBHOOK_PRINCIPAL = "github-webhook"
RECEIPT_STATUS = {
    Receipt.ACCEPTED: status.HTTP_202_ACCEPTED,
    Receipt.IGNORED: status.HTTP_204_NO_CONTENT,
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


def webhook_router(max_body_bytes: int) -> APIRouter:
    """The GitHub webhook intake, refusing bodies over `max_body_bytes`."""
    router = APIRouter()

    @router.post("/webhooks/github", include_in_schema=False)
    async def github_webhook(
        request: Request,
        receiver: Annotated[WebhookReceiver, Depends(get_receiver)],
        x_github_event: Annotated[str, Header()] = "",
        x_github_delivery: Annotated[str, Header()] = "",
        x_hub_signature_256: Annotated[str | None, Header()] = None,
    ) -> Response:
        body = await read_body(request, max_body_bytes)
        if body is None:
            return Response(status_code=status.HTTP_413_CONTENT_TOO_LARGE)
        try:
            receipt = await receiver.receive(
                x_github_event, x_github_delivery, x_hub_signature_256, body
            )
        except InvalidSignatureError:
            return Response(status_code=status.HTTP_401_UNAUTHORIZED)
        except InvalidWebhookError:
            answer = status.HTTP_400_BAD_REQUEST
        except KafkaError:
            answer = status.HTTP_503_SERVICE_UNAVAILABLE
        else:
            answer = RECEIPT_STATUS[receipt]
        authenticated_as(request, GITHUB_WEBHOOK_PRINCIPAL)
        return Response(status_code=answer)

    return router
