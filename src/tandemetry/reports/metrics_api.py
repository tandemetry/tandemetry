from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager

import httpx
from pydantic import ValidationError

from tandemetry.metrics.report import (
    AgentReport,
    AgentWeek,
    CohortReport,
    CohortWeek,
    MetricsUnavailableError,
    WeekRange,
)
from tandemetry.settings import ReportSettings

COHORTS_PATH = "/api/v1/metrics/cohorts"
AGENTS_PATH = "/api/v1/metrics/agents"
REFUSED_KEY_STATUSES = frozenset((401, 403))


class HttpMetricsReader:
    """Reads metrics from the Metrics API of a running `serve`."""

    def __init__(self, http: httpx.AsyncClient) -> None:
        self._http = http

    async def cohort_weeks(self, weeks: WeekRange, repo: str | None) -> Sequence[CohortWeek]:
        return (await self._get(COHORTS_PATH, weeks, repo, CohortReport)).weeks

    async def agent_weeks(self, weeks: WeekRange, repo: str | None) -> Sequence[AgentWeek]:
        return (await self._get(AGENTS_PATH, weeks, repo, AgentReport)).weeks

    async def _get[Report: (CohortReport, AgentReport)](
        self, path: str, weeks: WeekRange, repo: str | None, model: type[Report]
    ) -> Report:
        params = {"from": weeks.start.isoformat(), "to": weeks.end.isoformat()}
        if repo is not None:
            params["repo"] = repo
        try:
            response = await self._http.get(path, params=params)
        except httpx.RequestError as error:
            raise MetricsUnavailableError(f"{path}: {type(error).__name__}") from None
        if response.status_code in REFUSED_KEY_STATUSES:
            raise MetricsUnavailableError(
                f"{path}: HTTP {response.status_code}, "
                "the key is unknown, expired, revoked or lacks metrics:read"
            )
        if not response.is_success:
            raise MetricsUnavailableError(f"{path}: HTTP {response.status_code}")
        try:
            return model.model_validate_json(response.content)
        except ValidationError:
            raise MetricsUnavailableError(f"{path}: not a metrics report") from None


@asynccontextmanager
async def http_metrics_reader(settings: ReportSettings) -> AsyncIterator[HttpMetricsReader]:
    """A reader on the configured Metrics API, open for the block."""
    async with httpx.AsyncClient(
        base_url=str(settings.api_url),
        headers={b"Authorization": f"Bearer {settings.api_key.get_secret_value()}".encode()},
        timeout=settings.api_timeout_s,
    ) as http:
        yield HttpMetricsReader(http)
