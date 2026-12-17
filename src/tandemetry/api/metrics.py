import logging
import secrets
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import SecretStr, ValidationError

from tandemetry.api.observability import authenticated_as
from tandemetry.api.rate_limit import RateLimits
from tandemetry.metrics.report import (
    AgentReport,
    CohortReport,
    MetricsReader,
    MetricsUnavailableError,
    WeekRange,
)

logger = logging.getLogger(__name__)

METRICS_API_PRINCIPAL = "metrics-token"


def utc_today() -> date:
    return datetime.now(UTC).date()


@dataclass(frozen=True)
class MetricsAccess:
    """The metrics the routes read and the token that guards them."""

    reader: MetricsReader
    token: SecretStr
    default_weeks: int
    today: Callable[[], date] = utc_today


def get_access(request: Request) -> MetricsAccess:
    access: MetricsAccess = request.app.state.metrics
    return access


def require_token(
    request: Request,
    access: Annotated[MetricsAccess, Depends(get_access)],
    credentials: Annotated[
        HTTPAuthorizationCredentials | None, Depends(HTTPBearer(auto_error=False))
    ],
) -> None:
    """Reject the request unless it carries the configured bearer token."""
    expected = access.token.get_secret_value().encode()
    if credentials is None or not secrets.compare_digest(
        credentials.credentials.encode(), expected
    ):
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, headers={"WWW-Authenticate": "Bearer"})
    authenticated_as(request, METRICS_API_PRINCIPAL)


def week_range(
    access: Annotated[MetricsAccess, Depends(get_access)],
    start: Annotated[date | None, Query(alias="from")] = None,
    end: Annotated[date | None, Query(alias="to")] = None,
) -> WeekRange:
    """The requested weeks, snapped to Mondays, with the configured default length."""
    try:
        return WeekRange.of(start, end, access.today(), access.default_weeks)
    except ValidationError as error:
        raise invalid_range(str(error.errors()[0]["msg"])) from error
    except OverflowError as error:
        raise invalid_range(str(error)) from error


Repository = Annotated[
    str | None,
    Query(
        pattern=r"^[\w.-]+/[\w.-]+$",
        max_length=140,
        description="Only this repository, as owner/name (any of its names, case ignored)",
    ),
]


def invalid_range(message: str) -> RequestValidationError:
    return RequestValidationError([{"type": "value_error", "loc": ("query",), "msg": message}])


def metrics_router(limits: RateLimits) -> APIRouter:
    """The read-only metrics routes, behind the client's rate limit, the token and its limit."""
    router = APIRouter(
        prefix="/api/v1",
        dependencies=[
            Depends(limits.limit_client),
            Depends(require_token),
            Depends(limits.limit_key),
        ],
    )

    @router.get("/metrics/cohorts")
    async def cohort_metrics(
        access: Annotated[MetricsAccess, Depends(get_access)],
        weeks: Annotated[WeekRange, Depends(week_range)],
        repo: Repository = None,
    ) -> CohortReport:
        """Weekly metrics and 14-day outcomes per cohort: agent, human and mixed."""
        rows = await read_metrics(access.reader.cohort_weeks(weeks, repo))
        return CohortReport(start=weeks.start, end=weeks.end, repo=repo, weeks=rows)

    @router.get("/metrics/agents")
    async def agent_metrics(
        access: Annotated[MetricsAccess, Depends(get_access)],
        weeks: Annotated[WeekRange, Depends(week_range)],
        repo: Repository = None,
    ) -> AgentReport:
        """Weekly metrics, autonomy and 14-day outcomes per coding agent."""
        rows = await read_metrics(access.reader.agent_weeks(weeks, repo))
        return AgentReport(start=weeks.start, end=weeks.end, repo=repo, weeks=rows)

    @router.get("/openapi.json", include_in_schema=False)
    async def openapi(request: Request) -> dict[str, Any]:
        schema: dict[str, Any] = request.app.openapi()
        return schema

    return router


async def read_metrics[T](read: Awaitable[T]) -> T:
    try:
        return await read
    except MetricsUnavailableError as error:
        logger.warning("metrics unavailable", exc_info=error)
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE) from error
