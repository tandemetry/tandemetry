import re

import pytest

from tandemetry.metrics.report import AgentWeek, CohortWeek, WeekMetrics
from tandemetry.storage.clickhouse_metrics import AGENT_WEEKS, COHORT_WEEKS

SELECTED = re.compile(r"^\s+[mo]\.\w+ AS (\w+),?$", re.MULTILINE)


@pytest.mark.parametrize(("query", "row"), [(COHORT_WEEKS, CohortWeek), (AGENT_WEEKS, AgentWeek)])
def test_each_query_selects_exactly_the_fields_of_its_row(
    query: str, row: type[WeekMetrics]
) -> None:
    assert sorted(SELECTED.findall(query)) == sorted(row.model_fields)
