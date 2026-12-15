from time import perf_counter
from typing import Protocol

from starlette.routing import Route
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from tandemetry.clock import Stopwatch

UNMATCHED = "unmatched"
OTHER_METHOD = "OTHER"
KNOWN_METHODS = frozenset(("GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"))
STATUS_BEFORE_RESPONSE = 500


class HttpMetrics(Protocol):
    def http_request_done(self, method: str, route: str, status: int, seconds: float) -> None:
        """Record one answered request by method, route template and status."""


class HttpMetricsMiddleware:
    """Records every HTTP request by method, route template, status and duration."""

    def __init__(
        self, app: ASGIApp, metrics: HttpMetrics, stopwatch: Stopwatch = perf_counter
    ) -> None:
        self._app = app
        self._metrics = metrics
        self._stopwatch = stopwatch

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        started = self._stopwatch()
        status = STATUS_BEFORE_RESPONSE

        async def send_noting_status(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        try:
            await self._app(scope, receive, send_noting_status)
        except Exception:
            self._record(scope, status, started)
            raise
        self._record(scope, status, started)

    def _record(self, scope: Scope, status: int, started: float) -> None:
        self._metrics.http_request_done(
            _method(scope), _route(scope), status, self._stopwatch() - started
        )


def _method(scope: Scope) -> str:
    method: str = scope["method"]
    return method if method in KNOWN_METHODS else OTHER_METHOD


def _route(scope: Scope) -> str:
    route = scope.get("route")
    return route.path if isinstance(route, Route) else UNMATCHED
