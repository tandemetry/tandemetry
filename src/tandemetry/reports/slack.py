from collections.abc import Callable, Mapping, Sequence
from datetime import date, timedelta
from typing import Annotated, Literal, Protocol

from pydantic import BaseModel, ConfigDict, Field

from tandemetry.attribution.engine import AttributionLabel
from tandemetry.metrics.report import CohortWeek
from tandemetry.reports.weekly import WeeklyReport

MAX_HEADER_LENGTH = 150
MAX_TEXT_LENGTH = 3000
MAX_AGENTS = 5
MAX_AGENT_NAME_LENGTH = 40
NO_DATA = "-"
NO_PULL_REQUESTS = "0% (0)"
PR_SHARE = "PR share"
COLUMNS: Mapping[AttributionLabel, str] = {
    AttributionLabel.AGENT: "Agents",
    AttributionLabel.HUMAN: "Humans",
    AttributionLabel.MIXED: "Mixed",
}
ALWAYS_SHOWN = (AttributionLabel.AGENT, AttributionLabel.HUMAN)
ESCAPES = str.maketrans({"&": "&amp;", "<": "&lt;", ">": "&gt;"})

Cell = Callable[[CohortWeek], str]


class PlainText(BaseModel):
    model_config = ConfigDict(frozen=True)

    type: Literal["plain_text"] = "plain_text"
    text: str = Field(max_length=MAX_HEADER_LENGTH)


class Markdown(BaseModel):
    model_config = ConfigDict(frozen=True)

    type: Literal["mrkdwn"] = "mrkdwn"
    text: str = Field(max_length=MAX_TEXT_LENGTH)
    verbatim: Literal[True] = True


class HeaderBlock(BaseModel):
    model_config = ConfigDict(frozen=True)

    type: Literal["header"] = "header"
    text: PlainText


class SectionBlock(BaseModel):
    model_config = ConfigDict(frozen=True)

    type: Literal["section"] = "section"
    text: Markdown


class ContextBlock(BaseModel):
    model_config = ConfigDict(frozen=True)

    type: Literal["context"] = "context"
    elements: tuple[Markdown, ...]


Block = Annotated[HeaderBlock | SectionBlock | ContextBlock, Field(discriminator="type")]


class SlackMessage(BaseModel):
    """The body of a Slack incoming webhook request."""

    model_config = ConfigDict(frozen=True)

    text: str
    blocks: tuple[Block, ...]


class MessageRefusedError(Exception):
    """The message was certainly not posted."""


class DeliveryUnconfirmedError(Exception):
    """The message may have been posted; sending it again could repeat it."""


class MessageSender(Protocol):
    async def send(self, message: SlackMessage) -> None: ...


def week_label(week: date) -> str:
    """The days of the week that starts on `week`, such as `Dec 14-20, 2026`."""
    end = week + timedelta(days=6)
    if week.month == end.month:
        return f"{week:%b} {week.day}-{end.day}, {end.year}"
    year = "" if week.year == end.year else f", {week.year}"
    return f"{week:%b} {week.day}{year} - {end:%b} {end.day}, {end.year}"


def ratio(rate: float | None, part: int, whole: int) -> str:
    return NO_DATA if rate is None else f"{rate:.0%} ({part}/{whole})"


ACTIVITY_ROWS: Mapping[str, Cell] = {
    PR_SHARE: lambda row: f"{row.pr_share:.0%} ({row.pull_requests})",
    "Merge rate": lambda row: ratio(row.merge_rate, row.merged, row.closed),
    "CI failures": lambda row: ratio(row.ci_failure_rate, row.ci_failed, row.pull_requests),
}
OUTCOME_ROWS: Mapping[str, Cell] = {
    "Reverted": lambda row: ratio(row.revert_rate, row.reverted, row.settled),
    "Reworked": lambda row: ratio(row.rework_rate, row.reworked, row.settled),
}


def table(rows: Mapping[str, Cell], weeks: Sequence[CohortWeek]) -> str:
    """Cohorts side by side in monospace; mixed only when present, `-` where nothing is measured."""
    by_cohort = {week.cohort: week for week in weeks}
    shown = [cohort for cohort in COLUMNS if cohort in ALWAYS_SHOWN or cohort in by_cohort]
    lines = [("", *(COLUMNS[cohort] for cohort in shown))]
    for label, cell in rows.items():
        present = {cohort: cell(week) for cohort, week in by_cohort.items()}
        absent = NO_PULL_REQUESTS if label == PR_SHARE else NO_DATA
        lines.append((label, *(present.get(cohort, absent) for cohort in shown)))
    widths = [max(map(len, column)) for column in zip(*lines, strict=True)]
    text = "\n".join(
        "  ".join(cell.ljust(width) for cell, width in zip(line, widths, strict=True)).rstrip()
        for line in lines
    )
    return f"```\n{text}\n```"


def agent_name(name: str) -> str:
    """An agent name on one line, shortened, that Slack never reads as a mention or a link."""
    line = " ".join(name.split())
    if len(line) > MAX_AGENT_NAME_LENGTH:
        line = f"{line[: MAX_AGENT_NAME_LENGTH - 3]}..."
    return line.translate(ESCAPES)


def top_agents(report: WeeklyReport) -> str:
    if not report.agents:
        return "*Top agents:* none"
    named = [f"{agent_name(row.agent)} {row.pull_requests}" for row in report.agents[:MAX_AGENTS]]
    if hidden := len(report.agents) - len(named):
        named.append(f"and {hidden} more")
    return f"*Top agents by PRs:* {', '.join(named)}"


def activity_sections(report: WeeklyReport) -> list[str]:
    if not report.activity:
        return ["No pull requests were opened this week."]
    return [table(ACTIVITY_ROWS, report.activity), top_agents(report)]


def outcome_section(report: WeeklyReport) -> str:
    title = f"*Reverts and rework:* PRs opened {week_label(report.outcome_week)}"
    merged = sum(row.merged for row in report.outcomes)
    if not merged:
        return f"{title}\nNone of them was merged."
    settled = sum(row.settled for row in report.outcomes)
    coverage = f"{settled} of {merged} merged PRs are past their 14 days."
    return f"{title}\n{table(OUTCOME_ROWS, report.outcomes)}\n{coverage}"


def slack_message(report: WeeklyReport) -> SlackMessage:
    """The weekly report as one Slack message: cohorts and agents only, never developers."""
    title = f"Agents vs humans: {week_label(report.activity_week)}"
    opened = sum(row.pull_requests for row in report.activity)
    sections = [*activity_sections(report), outcome_section(report)]
    note = "Weeks run Monday to Sunday, UTC. Agents that leave no trace count as humans."
    return SlackMessage(
        text=f"{title}. PRs opened: {opened}.",
        blocks=(
            HeaderBlock(text=PlainText(text=title)),
            *(SectionBlock(text=Markdown(text=section)) for section in sections),
            ContextBlock(elements=(Markdown(text=note),)),
        ),
    )
