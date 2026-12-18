from collections.abc import Callable, Sequence
from datetime import UTC, date, datetime, timedelta

from tandemetry.api.metrics import MetricsAccess, utc_today
from tandemetry.api.rate_limit import RateLimits
from tandemetry.auth.api_keys import ApiKey, ApiKeys, Scope, secret_digest
from tandemetry.metrics.report import AgentWeek, CohortWeek, MetricsReader, WeekRange
from tests.fakes import FakeApiKeyStore, FakeMetrics

NO_LIMITS = RateLimits(FakeMetrics(), None, None)
NOW = datetime(2026, 12, 10, 9, 0, tzinfo=UTC)
READ = frozenset({Scope.METRICS_READ})
SECRET = "s" * 32
READER_ID = "reader01"


def bearer(key_id: str, secret: str = SECRET) -> dict[str, str]:
    return {"Authorization": f"Bearer tdm_{key_id}_{secret}"}


AUTHORIZED = bearer(READER_ID)


def active_key(key_id: str = READER_ID, scopes: frozenset[Scope] = READ) -> ApiKey:
    return ApiKey(key_id, key_id, scopes, NOW - timedelta(days=1), NOW + timedelta(days=1))


def key_store(*keys: ApiKey) -> FakeApiKeyStore:
    store = FakeApiKeyStore()
    for key in keys:
        store.keys[key.id] = key
        store.digests[key.id] = secret_digest(SECRET)
    return store


def metrics_access(
    reader: MetricsReader | None = None,
    store: FakeApiKeyStore | None = None,
    today: Callable[[], date] = utc_today,
) -> MetricsAccess:
    keys = ApiKeys(store or key_store(active_key()), lambda: NOW)
    return MetricsAccess(reader or FakeMetricsReader(), keys, 12, today)


class FakeMetricsReader:
    def __init__(
        self,
        cohort_rows: Sequence[CohortWeek] = (),
        agent_rows: Sequence[AgentWeek] = (),
        error: Exception | None = None,
    ) -> None:
        self._cohort_rows = cohort_rows
        self._agent_rows = agent_rows
        self._error = error
        self.ranges: list[WeekRange] = []
        self.repos: list[str | None] = []

    async def cohort_weeks(self, weeks: WeekRange, repo: str | None) -> Sequence[CohortWeek]:
        self._read(weeks, repo)
        return self._cohort_rows

    async def agent_weeks(self, weeks: WeekRange, repo: str | None) -> Sequence[AgentWeek]:
        self._read(weeks, repo)
        return self._agent_rows

    def _read(self, weeks: WeekRange, repo: str | None) -> None:
        self.ranges.append(weeks)
        self.repos.append(repo)
        if self._error is not None:
            raise self._error
