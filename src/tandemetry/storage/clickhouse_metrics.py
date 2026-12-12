from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager

from clickhouse_connect.driver.exceptions import Error as ClickHouseError

from tandemetry.metrics.report import CohortWeek, MetricsUnavailableError, WeekRange
from tandemetry.settings import ClickHouseSettings
from tandemetry.storage.clickhouse import RowQuerier, clickhouse_client

COHORT_WEEKS = """
SELECT
    m.week AS week,
    m.cohort AS cohort,
    m.pull_requests AS pull_requests,
    m.pr_share AS pr_share,
    m.closed AS closed,
    m.merged AS merged,
    m.merge_rate AS merge_rate,
    m.ci_failed AS ci_failed,
    m.ci_failure_rate AS ci_failure_rate,
    m.median_hours_to_first_review AS median_hours_to_first_review,
    m.median_hours_to_merge AS median_hours_to_merge,
    o.settled AS settled,
    o.reverted AS reverted,
    o.revert_rate AS revert_rate,
    o.reworked AS reworked,
    o.rework_rate AS rework_rate
FROM weekly_cohort_metrics AS m
LEFT JOIN (
    SELECT * FROM weekly_cohort_outcomes WHERE week BETWEEN {start:Date} AND {end:Date}
) AS o ON o.week = m.week AND o.cohort = m.cohort
WHERE m.week BETWEEN {start:Date} AND {end:Date}
ORDER BY week, cohort
"""


class ClickHouseMetricsReader:
    """Reads the weekly metric and outcome views."""

    def __init__(self, client: RowQuerier) -> None:
        self._client = client

    async def cohort_weeks(self, weeks: WeekRange) -> Sequence[CohortWeek]:
        try:
            result = await self._client.query(
                COHORT_WEEKS, parameters={"start": weeks.start, "end": weeks.end}
            )
        except ClickHouseError as error:
            raise MetricsUnavailableError(str(error)) from error
        return [
            CohortWeek.model_validate(dict(zip(result.column_names, row, strict=True)))
            for row in result.result_rows
        ]


@asynccontextmanager
async def clickhouse_metrics_reader(
    settings: ClickHouseSettings,
) -> AsyncIterator[ClickHouseMetricsReader]:
    """A metrics reader on the configured ClickHouse database, open for the block."""
    async with clickhouse_client(settings) as client:
        yield ClickHouseMetricsReader(client)
