from collections.abc import Sequence
from datetime import date

import pytest

from tandemetry.attribution.engine import AttributionLabel
from tandemetry.metrics.report import AgentWeek, CohortWeek
from tandemetry.reports.slack import (
    ContextBlock,
    HeaderBlock,
    SectionBlock,
    SlackMessage,
    slack_message,
    week_label,
)
from tandemetry.reports.weekly import WeeklyReport
from tests.reports.builders import ACTIVITY_WEEK, OUTCOME_WEEK, agent_week, cohort_week

AGENT, HUMAN, MIXED = AttributionLabel.AGENT, AttributionLabel.HUMAN, AttributionLabel.MIXED


def message(
    activity: Sequence[CohortWeek] = (),
    outcomes: Sequence[CohortWeek] = (),
    agents: Sequence[AgentWeek] = (),
) -> SlackMessage:
    return slack_message(WeeklyReport(ACTIVITY_WEEK, OUTCOME_WEEK, activity, outcomes, agents))


def sections(built: SlackMessage) -> list[str]:
    return [block.text.text for block in built.blocks if isinstance(block, SectionBlock)]


def test_a_full_week_shows_every_rate_with_its_counts() -> None:
    built = message(
        activity=[
            cohort_week(ACTIVITY_WEEK, AGENT, pull_requests=20, total=50, merged=18),
            cohort_week(ACTIVITY_WEEK, HUMAN, pull_requests=25, total=50, merged=20),
            cohort_week(ACTIVITY_WEEK, MIXED, pull_requests=5, total=50, merged=4),
        ],
        outcomes=[
            cohort_week(OUTCOME_WEEK, AGENT, merged=10, settled=10),
            cohort_week(OUTCOME_WEEK, HUMAN, merged=10, settled=8),
        ],
        agents=[agent_week("Claude Code", 14), agent_week("Devin", 6)],
    )
    header, *_, note = built.blocks
    assert isinstance(header, HeaderBlock) and isinstance(note, ContextBlock)
    assert header.text.text == "Agents vs humans: Dec 14-20, 2026"
    assert built.text == "Agents vs humans: Dec 14-20, 2026. PRs opened: 50."
    assert sections(built) == [
        "```\n"
        "             Agents       Humans       Mixed\n"
        "PR share     40% (20)     50% (25)     10% (5)\n"
        "Merge rate   90% (18/20)  80% (20/25)  80% (4/5)\n"
        "CI failures  5% (1/20)    4% (1/25)    20% (1/5)\n"
        "```",
        "*Top agents by PRs:* Claude Code 14, Devin 6",
        "*Reverts and rework:* PRs opened Nov 30 - Dec 6, 2026\n"
        "```\n"
        "          Agents      Humans\n"
        "Reverted  10% (1/10)  12% (1/8)\n"
        "Reworked  0% (0/10)   0% (0/8)\n"
        "```\n"
        "18 of 20 merged PRs are past their 14 days.",
    ]


def test_an_absent_cohort_has_a_zero_share_and_no_rates() -> None:
    activity, _, outcomes = sections(
        message(
            activity=[cohort_week(ACTIVITY_WEEK, HUMAN)],
            outcomes=[cohort_week(OUTCOME_WEEK, HUMAN, merged=3, settled=0)],
        )
    )
    assert activity.splitlines()[2:4] == [
        "PR share     0% (0)  50% (10)",
        "Merge rate   -       80% (8/10)",
    ]
    assert outcomes.splitlines()[3:5] == ["Reverted  -       -", "Reworked  -       -"]
    assert "0 of 3 merged PRs" in outcomes


def test_a_week_without_pull_requests_says_so() -> None:
    assert sections(message()) == [
        "No pull requests were opened this week.",
        "*Reverts and rework:* PRs opened Nov 30 - Dec 6, 2026\nNone of them was merged.",
    ]


def test_only_the_busiest_agents_are_named() -> None:
    names = [agent_week(f"agent-{number}") for number in range(7)]
    top = sections(message([cohort_week(ACTIVITY_WEEK, AGENT)], agents=names))[1]
    assert top.endswith("agent-3 1, agent-4 1, and 2 more")


@pytest.mark.parametrize(
    ("name", "shown"),
    [
        ("<!channel>", "&lt;!channel&gt;"),
        ("R&D\n<https://evil.test|bot>", "R&amp;D &lt;https://evil.test|bot&gt;"),
        ("x" * 41, f"{'x' * 37}..."),
    ],
)
def test_an_agent_name_cannot_become_slack_markup(name: str, shown: str) -> None:
    built = message([cohort_week(ACTIVITY_WEEK, AGENT)], agents=[agent_week(name)])
    assert sections(built)[1] == f"*Top agents by PRs:* {shown} 1"
    assert name not in built.text


def test_the_longest_names_still_fit_a_section() -> None:
    names = [agent_week("&" * 500) for _ in range(9)]
    assert message([cohort_week(ACTIVITY_WEEK, AGENT)], agents=names)


@pytest.mark.parametrize(
    ("week", "label"),
    [
        (date(2026, 12, 14), "Dec 14-20, 2026"),
        (date(2026, 11, 30), "Nov 30 - Dec 6, 2026"),
        (date(2026, 12, 28), "Dec 28, 2026 - Jan 3, 2027"),
    ],
)
def test_a_week_is_named_by_its_days(week: date, label: str) -> None:
    assert week_label(week) == label
