from datetime import date
from typing import Any

from tandemetry.attribution.engine import AttributionLabel
from tandemetry.metrics.report import AgentWeek, CohortWeek

TUESDAY = date(2026, 12, 22)
ACTIVITY_WEEK = date(2026, 12, 14)
OUTCOME_WEEK = date(2026, 11, 30)


def week_metrics(pull_requests: int, total: int, merged: int, settled: int) -> dict[str, Any]:
    return {
        "pull_requests": pull_requests,
        "pr_share": pull_requests / total,
        "closed": pull_requests,
        "merged": merged,
        "merge_rate": merged / pull_requests,
        "ci_failed": 1,
        "ci_failure_rate": 1 / pull_requests,
        "median_hours_to_first_review": None,
        "median_hours_to_merge": None,
        "settled": settled,
        "reverted": min(settled, 1),
        "revert_rate": 1 / settled if settled else None,
        "reworked": 0,
        "rework_rate": 0.0 if settled else None,
    }


def cohort_week(
    week: date,
    cohort: AttributionLabel,
    pull_requests: int = 10,
    total: int = 20,
    merged: int = 8,
    settled: int = 0,
) -> CohortWeek:
    metrics = week_metrics(pull_requests, total, merged, settled)
    return CohortWeek(week=week, cohort=cohort, **metrics)


def agent_week(agent: str, pull_requests: int = 1) -> AgentWeek:
    return AgentWeek(
        week=ACTIVITY_WEEK,
        agent=agent,
        mixed=0,
        merged_autonomously=0,
        autonomy=None,
        **week_metrics(pull_requests, 100, 0, 0),
    )
