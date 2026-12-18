from dataclasses import dataclass
from time import perf_counter
from typing import Any, Protocol

from fastapi import Request
from starlette.routing import Route
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from tandemetry.clock import Stopwatch

UNMATCHED = "unmatched"
OTHER_METHOD = "OTHER"
KNOWN_METHODS = frozenset(("GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"))
STATUS_BEFORE_RESPONSE = 500
AUTH_FAILURE_STATUSES = frozenset((401, 403))
PRINCIPAL = "principal"
REPLAYED = "replayed"


@dataclass(frozen=True)
class AnsweredRequest:
    """One answered HTTP request as the audit log keeps it: no credential, path or query."""

    method: str
    route: str
    status: int
    seconds: float
    principal: str | None
    client: str | None
    replayed: bool = False


class HttpMetrics(Protocol):
    def http_request_done(self, method: str, route: str, status: int, seconds: float) -> None:
        """Record one answered request by method, route template and status."""

    def http_auth_failed(self, route: str) -> None:
        """Count one request refused for missing or invalid credentials."""


class AuditLog(Protocol):
    def request_answered(self, request: AnsweredRequest) -> None:
        """Keep a record of one answered request."""


def authenticated_as(request: Request, principal: str) -> None:
    """Name who sent `request`, as its audit record shows it."""
    request.scope.setdefault("state", {})[PRINCIPAL] = principal


def marked_replayed(request: Request) -> None:
    """Mark `request` as a replayed delivery in its audit record."""
    request.scope.setdefault("state", {})[REPLAYED] = True


class RequestRecordingMiddleware:
    """Records every HTTP request in the metrics and, unless its route is exempt, the audit log."""

    def __init__(
        self,
        app: ASGIApp,
        metrics: HttpMetrics,
        audit: AuditLog,
        unaudited_routes: frozenset[str] = frozenset(),
        stopwatch: Stopwatch = perf_counter,
    ) -> None:
        self._app = app
        self._metrics = metrics
        self._audit = audit
        self._unaudited_routes = unaudited_routes
        self._stopwatch = stopwatch

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        started = self._stopwatch()
        state: dict[str, Any] = scope.setdefault("state", {})
        status = STATUS_BEFORE_RESPONSE

        async def send_noting_status(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        try:
            await self._app(scope, receive, send_noting_status)
        except Exception:
            self._record(scope, state, status, started)
            raise
        self._record(scope, state, status, started)

    def _record(self, scope: Scope, state: dict[str, Any], status: int, started: float) -> None:
        request = AnsweredRequest(
            method=_method(scope),
            route=route_template(scope),
            status=status,
            seconds=self._stopwatch() - started,
            principal=state.get(PRINCIPAL),
            client=_client(scope),
            replayed=state.get(REPLAYED, False),
        )
        self._metrics.http_request_done(
            request.method, request.route, request.status, request.seconds
        )
        if status in AUTH_FAILURE_STATUSES:
            self._metrics.http_auth_failed(request.route)
        if request.route not in self._unaudited_routes:
            self._audit.request_answered(request)


def _method(scope: Scope) -> str:
    method: str = scope["method"]
    return method if method in KNOWN_METHODS else OTHER_METHOD


def route_template(scope: Scope) -> str:
    """The template of the route that matched, or `unmatched`."""
    route = scope.get("route")
    return route.path if isinstance(route, Route) else UNMATCHED


def _client(scope: Scope) -> str | None:
    client = scope.get("client")
    return None if client is None else str(client[0])
