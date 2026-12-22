import asyncio
from datetime import date, timedelta

import pytest

from tandemetry.attribution.engine import AttributionLabel
from tandemetry.metrics.report import WeekRange
from tandemetry.reports.weekly import read_weekly_report
from tests.api.fakes import FakeMetricsReader
from tests.reports.builders import (
    ACTIVITY_WEEK,
    OUTCOME_WEEK,
    TUESDAY,
    agent_week,
    cohort_week,
)


@pytest.mark.parametrize(
    ("today", "activity_week"),
    [
        (date(2026, 12, 20), date(2026, 12, 7)),
        (date(2026, 12, 21), date(2026, 12, 14)),
        (date(2026, 12, 27), date(2026, 12, 14)),
        (date(2027, 1, 4), date(2026, 12, 28)),
    ],
)
def test_the_last_complete_week_is_reported_with_outcomes_two_weeks_older(
    today: date, activity_week: date
) -> None:
    reader = FakeMetricsReader()
    report = asyncio.run(read_weekly_report(reader, today))
    outcome_week = activity_week - timedelta(days=14)
    assert (report.activity_week, report.outcome_week) == (activity_week, outcome_week)
    assert reader.ranges == [
        WeekRange(start=outcome_week, end=activity_week),
        WeekRange(start=activity_week, end=activity_week),
    ]
    assert reader.repos == [None, None]


def test_the_newest_outcome_week_is_past_its_fourteen_days_on_a_monday() -> None:
    monday = date(2026, 12, 21)
    report = asyncio.run(read_weekly_report(FakeMetricsReader(), monday))
    last_opened = report.outcome_week + timedelta(days=6)
    assert last_opened + timedelta(days=14) < monday


def test_rows_go_to_their_own_week_and_the_week_between_is_left_out() -> None:
    agent, human = AttributionLabel.AGENT, AttributionLabel.HUMAN
    between = ACTIVITY_WEEK - timedelta(days=7)
    rows = [
        cohort_week(OUTCOME_WEEK, agent),
        cohort_week(between, agent),
        cohort_week(ACTIVITY_WEEK, agent),
        cohort_week(ACTIVITY_WEEK, human),
    ]
    report = asyncio.run(read_weekly_report(FakeMetricsReader(rows), TUESDAY))
    assert report.outcomes == rows[:1]
    assert report.activity == rows[2:]


def test_agents_are_ordered_by_pull_requests_then_name() -> None:
    agents = [agent_week("Devin", 2), agent_week("Cursor", 2), agent_week("Claude Code", 7)]
    report = asyncio.run(read_weekly_report(FakeMetricsReader(agent_rows=agents), TUESDAY))
    assert [row.agent for row in report.agents] == ["Claude Code", "Cursor", "Devin"]
