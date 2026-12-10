import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Self

from pydantic import BaseModel, ConfigDict, computed_field, model_validator

from tandemetry.attribution.catalog import Confidence, Signal, SignalKind, SignatureCatalog
from tandemetry.events.payloads import Commit, PullRequest

TRAILER_EMAIL = re.compile(r"^co-authored-by:[^<\n]*<([^>\n]+)>", re.IGNORECASE | re.MULTILINE)
MARKDOWN_LINK = re.compile(r"\[([^\]]*)\]\([^)]*\)")
WHITESPACE = re.compile(r"\s+")


class AttributionLabel(StrEnum):
    AGENT = "agent"
    HUMAN = "human"
    MIXED = "mixed"


class Attribution(BaseModel):
    """Who authored a pull request, with the catalog signal that decided it."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    label: AttributionLabel
    agent: str | None = None
    rule: Signal | None = None

    @model_validator(mode="after")
    def _agent_and_rule_explain_the_label(self) -> Self:
        explained = self.agent is not None and self.rule is not None
        unexplained = self.agent is None and self.rule is None
        if self.label is AttributionLabel.HUMAN and not unexplained:
            raise ValueError("a human attribution has no agent and no rule")
        if self.label is not AttributionLabel.HUMAN and not explained:
            raise ValueError(f"a {self.label} attribution needs an agent and a rule")
        return self

    @computed_field  # type: ignore[prop-decorator]
    @property
    def confidence(self) -> Confidence | None:
        """Confidence of the matched rule; None for human work."""
        return self.rule.confidence if self.rule else None


def _normalized_text(text: str) -> str:
    return WHITESPACE.sub(" ", MARKDOWN_LINK.sub(r"\1", text)).strip().casefold()


@dataclass(frozen=True)
class _CommitFacts:
    emails: frozenset[str]
    login: str | None

    @classmethod
    def of(cls, commit: Commit) -> Self:
        trailers = TRAILER_EMAIL.findall(commit.message)
        emails = frozenset(email.strip().casefold() for email in [commit.author_email, *trailers])
        login = commit.author_login.casefold() if commit.author_login else None
        return cls(emails=emails, login=login)

    def matches(self, signal: Signal) -> bool:
        value = signal.value.casefold()
        if signal.kind is SignalKind.COMMIT_TRAILER:
            return value in self.emails
        return signal.kind is SignalKind.BOT_ACCOUNT and value == self.login


@dataclass(frozen=True)
class _PullRequestFacts:
    author: str
    body: str
    branch: str
    labels: frozenset[str]
    commits: tuple[_CommitFacts, ...]

    @classmethod
    def of(cls, pull_request: PullRequest, commits: Sequence[Commit]) -> Self:
        return cls(
            author=pull_request.author.casefold(),
            body=_normalized_text(pull_request.body),
            branch=pull_request.head_branch.casefold(),
            labels=frozenset(label.casefold() for label in pull_request.labels),
            commits=tuple(_CommitFacts.of(commit) for commit in commits),
        )

    def authored_by(self, signal: Signal) -> bool:
        return signal.kind is SignalKind.BOT_ACCOUNT and signal.value.casefold() == self.author

    def has_commit_by(self, signal: Signal) -> bool:
        return any(commit.matches(signal) for commit in self.commits)

    def describes(self, signal: Signal) -> bool:
        return (
            signal.kind is SignalKind.DESCRIPTION_PHRASE
            and _normalized_text(signal.value) in self.body
        )

    def branched_from(self, signal: Signal) -> bool:
        return signal.kind is SignalKind.BRANCH_PREFIX and self.branch.startswith(
            signal.value.casefold()
        )

    def labelled(self, signal: Signal) -> bool:
        return signal.kind is SignalKind.LABEL and signal.value.casefold() in self.labels


RULES: tuple[Callable[[_PullRequestFacts, Signal], bool], ...] = (
    _PullRequestFacts.authored_by,
    _PullRequestFacts.has_commit_by,
    _PullRequestFacts.describes,
    _PullRequestFacts.branched_from,
    _PullRequestFacts.labelled,
)


class AttributionEngine:
    """Labels a pull request as agent, human or mixed work from catalog signals."""

    def __init__(self, catalogs: Sequence[SignatureCatalog]) -> None:
        self._catalogs = tuple(
            tuple((agent.name, signal) for agent in catalog.agents for signal in agent.signals)
            for catalog in catalogs
        )

    def attribute(self, pull_request: PullRequest, commits: Sequence[Commit]) -> Attribution:
        """Attribute a pull request using its latest snapshot and all of its commits."""
        facts = _PullRequestFacts.of(pull_request, commits)
        match = self._first_match(facts)
        if match is None:
            return Attribution(label=AttributionLabel.HUMAN)
        agent, signal = match
        agent_commits = sum(self._is_agent_commit(commit) for commit in facts.commits)
        mixed = 0 < agent_commits < len(facts.commits)
        label = AttributionLabel.MIXED if mixed else AttributionLabel.AGENT
        return Attribution(label=label, agent=agent, rule=signal)

    def _first_match(self, facts: _PullRequestFacts) -> tuple[str, Signal] | None:
        for signals in self._catalogs:
            for rule in RULES:
                match = next(
                    ((agent, signal) for agent, signal in signals if rule(facts, signal)), None
                )
                if match:
                    return match
        return None

    def _is_agent_commit(self, commit: _CommitFacts) -> bool:
        return any(commit.matches(signal) for signals in self._catalogs for _, signal in signals)
