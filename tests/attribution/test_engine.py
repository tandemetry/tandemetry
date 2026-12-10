from dataclasses import dataclass
from itertools import count
from pathlib import Path

import pytest

from tandemetry.attribution.catalog import (
    Confidence,
    SignalKind,
    SignatureCatalog,
    SignatureCatalogLoader,
)
from tandemetry.attribution.engine import Attribution, AttributionEngine, AttributionLabel
from tandemetry.events.payloads import Commit, PullRequest, PullRequestAction

HUMAN_LOGIN = "octocat"
HUMAN_EMAIL = "dev@example.com"
CLAUDE_TRAILER = "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
CUSTOM_CATALOG = """
agents:
  - name: Claude Code
    signals:
      - {kind: label, value: "ai-assisted", confidence: medium}
  - name: In-house Agent
    signals:
      - {kind: commit_trailer, value: "agent@corp.example", confidence: high}
      - {kind: bot_account, value: "corp-agent[bot]", confidence: high}
"""
_shas = count(1)


def pull_request(
    *,
    author: str = HUMAN_LOGIN,
    body: str = "Fixes a bug.",
    head_branch: str = "feature/fix",
    labels: tuple[str, ...] = (),
) -> PullRequest:
    return PullRequest(
        number=1,
        action=PullRequestAction.OPENED,
        author=author,
        body=body,
        head_branch=head_branch,
        labels=labels,
    )


def commit(
    *,
    author_login: str | None = HUMAN_LOGIN,
    author_email: str = HUMAN_EMAIL,
    message: str = "Fix the bug",
) -> Commit:
    return Commit(
        sha=f"{next(_shas):040x}",
        pull_request=1,
        author_login=author_login,
        author_email=author_email,
        message=message,
    )


def trailer_commit(trailer: str) -> Commit:
    return commit(message=f"Fix the bug\n\n{trailer}\n")


@dataclass(frozen=True)
class RealCase:
    source: str
    pull_request: PullRequest
    commits: tuple[Commit, ...]
    agent: str
    signal: str


REAL_CASES = (
    RealCase(
        "https://github.com/filippo-mazza/financial_simulator/pull/134",
        pull_request(author="Copilot"),
        (
            commit(
                author_login="Copilot", author_email="198982749+Copilot@users.noreply.github.com"
            ),
        ),
        "GitHub Copilot coding agent",
        "Copilot",
    ),
    RealCase(
        "https://github.com/microsoft/vscode/commit/58f5c3a6167cf1a2506b9497907b092dc44fea63",
        pull_request(),
        (
            trailer_commit(
                "Co-authored-by: copilot-swe-agent[bot] "
                "<198982749+Copilot@users.noreply.github.com>"
            ),
        ),
        "GitHub Copilot coding agent",
        "198982749+Copilot@users.noreply.github.com",
    ),
    RealCase(
        "https://github.com/microsoft/vscode/commit/10e411b6acd8d15f32e870e740dcc42f93a7f15f",
        pull_request(),
        (trailer_commit("Co-authored-by: Copilot <223556219+Copilot@users.noreply.github.com>"),),
        "GitHub Copilot coding agent",
        "223556219+Copilot@users.noreply.github.com",
    ),
    RealCase(
        "https://github.com/good2better/g2b-winkel/pull/526",
        pull_request(author="devin-ai-integration[bot]"),
        (),
        "Devin",
        "devin-ai-integration[bot]",
    ),
    RealCase(
        "https://github.com/RAWCoder123/Mise/pull/1160",
        pull_request(author="cursor[bot]", head_branch="cursor/fix-login-1a2b"),
        (),
        "Cursor",
        "cursor[bot]",
    ),
    RealCase(
        "https://github.com/microsoft/TypeScript/commit/e4b2d9af2fe098367dc2101f420835f8c0d3a048",
        pull_request(),
        (trailer_commit("Co-authored-by: Cursor <cursoragent@cursor.com>"),),
        "Cursor",
        "cursoragent@cursor.com",
    ),
    RealCase(
        "https://github.com/squirelworks/Graal_analysis/pull/278",
        pull_request(head_branch="cursor/add-dark-mode-3f9c"),
        (commit(),),
        "Cursor",
        "cursor/",
    ),
    RealCase(
        "https://github.com/Jokersochi/-/pull/226",
        pull_request(author="google-labs-jules[bot]"),
        (),
        "Google Jules",
        "google-labs-jules[bot]",
    ),
    RealCase(
        "https://github.com/vercel/next.js/commit/a117a672ede39bc7b8843101552a6e0d760d25b6",
        pull_request(),
        (trailer_commit("Co-Authored-By: Claude Code (kimi-k3) <noreply@anthropic.com>"),),
        "Claude Code",
        "noreply@anthropic.com",
    ),
    RealCase(
        "https://github.com/anthropics/claude-code/pull/280",
        pull_request(body="Adds docs.\n\n🤖 Generated with [Claude Code](https://claude.ai/code)"),
        (commit(),),
        "Claude Code",
        "Generated with Claude Code",
    ),
    RealCase(
        "https://github.com/ISRAEL-DUFF/taskiem/pull/172",
        pull_request(head_branch="claude/fix-flaky-test-x7Kq2"),
        (commit(),),
        "Claude Code",
        "claude/",
    ),
    RealCase(
        "https://github.com/react/react/commit/6e9c55c3a24f8b981c2883c2bb99b0aaf0e7d782",
        pull_request(),
        (trailer_commit("Co-authored-by: Codex <noreply@openai.com>"),),
        "OpenAI Codex",
        "noreply@openai.com",
    ),
    RealCase(
        "https://github.com/astral-sh/ruff/commit/6f86f83bf58cbf80af51536c4b4e9de8697af177",
        pull_request(),
        (trailer_commit("Co-authored-by: Codex <codex@openai.com>"),),
        "OpenAI Codex",
        "codex@openai.com",
    ),
    RealCase(
        "https://github.com/marinelj/finance-app/pull/13",
        pull_request(head_branch="codex/add-retry-logic"),
        (commit(),),
        "OpenAI Codex",
        "codex/",
    ),
    RealCase(
        "https://github.com/langchain-ai/langchain/commit/ce7d094fe0ed437036f1226f7ff8b4ba390efc74",
        pull_request(),
        (trailer_commit("Co-authored-by: open-swe[bot] <open-swe@users.noreply.github.com>"),),
        "Open SWE",
        "open-swe@users.noreply.github.com",
    ),
)


@pytest.fixture(scope="module")
def builtin() -> SignatureCatalog:
    return SignatureCatalogLoader().load()


@pytest.fixture(scope="module")
def engine(builtin: SignatureCatalog) -> AttributionEngine:
    return AttributionEngine([builtin])


@pytest.fixture
def custom_engine(builtin: SignatureCatalog, tmp_path: Path) -> AttributionEngine:
    path = tmp_path / "custom.yaml"
    path.write_text(CUSTOM_CATALOG, encoding="utf-8")
    return AttributionEngine([builtin, SignatureCatalogLoader(path).load()])


def test_every_catalog_agent_has_a_real_case(builtin: SignatureCatalog) -> None:
    assert {case.agent for case in REAL_CASES} == {agent.name for agent in builtin.agents}


@pytest.mark.parametrize("case", REAL_CASES, ids=[case.source for case in REAL_CASES])
def test_real_agent_pull_requests_are_attributed(engine: AttributionEngine, case: RealCase) -> None:
    attribution = engine.attribute(case.pull_request, case.commits)

    assert attribution.label is AttributionLabel.AGENT
    assert attribution.agent == case.agent
    assert attribution.rule is not None
    assert attribution.rule.value == case.signal


@pytest.mark.parametrize(
    "trailer",
    [
        "Co-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
        "Co-authored-by: renovate[bot] <29139614+renovate[bot]@users.noreply.github.com>",
        "Co-authored-by: github-actions[bot] "
        "<41898282+github-actions[bot]@users.noreply.github.com>",
        "Co-authored-by: Jane <jane@example.com>",
    ],
)
def test_automation_and_human_coauthors_are_human(engine: AttributionEngine, trailer: str) -> None:
    attribution = engine.attribute(pull_request(), [commit(), trailer_commit(trailer)])

    assert attribution == Attribution(label=AttributionLabel.HUMAN)
    assert attribution.confidence is None


def test_agent_trailer_on_some_commits_is_mixed(engine: AttributionEngine) -> None:
    commits = [trailer_commit(CLAUDE_TRAILER), commit(), trailer_commit(CLAUDE_TRAILER), commit()]

    attribution = engine.attribute(pull_request(), commits)

    assert attribution.label is AttributionLabel.MIXED
    assert attribution.agent == "Claude Code"
    assert attribution.confidence is Confidence.HIGH


def test_bot_pull_request_with_a_human_commit_is_mixed(engine: AttributionEngine) -> None:
    bot_commit = commit(author_login="cursor[bot]", author_email="cursoragent@cursor.com")

    alone = engine.attribute(pull_request(author="cursor[bot]"), [bot_commit])
    helped = engine.attribute(pull_request(author="cursor[bot]"), [bot_commit, commit()])

    assert alone.label is AttributionLabel.AGENT
    assert helped.label is AttributionLabel.MIXED
    assert helped.rule is not None
    assert helped.rule.kind is SignalKind.BOT_ACCOUNT


def test_human_pull_request_with_an_agent_authored_commit_is_mixed(
    engine: AttributionEngine,
) -> None:
    devin_commit = commit(author_login="devin-ai-integration[bot]", author_email="x@devin.example")

    attribution = engine.attribute(pull_request(), [commit(), devin_commit])

    assert attribution.label is AttributionLabel.MIXED
    assert attribution.agent == "Devin"


def test_description_phrase_without_agent_commits_is_agent(engine: AttributionEngine) -> None:
    body = "🤖 Generated with [Claude Code](https://claude.com/claude-code)"

    attribution = engine.attribute(pull_request(body=body), [commit(), commit()])

    assert attribution.label is AttributionLabel.AGENT
    assert attribution.confidence is Confidence.MEDIUM


@pytest.mark.parametrize(
    ("pr", "commits", "expected_kind"),
    [
        (pull_request(author="Copilot"), [trailer_commit(CLAUDE_TRAILER)], SignalKind.BOT_ACCOUNT),
        (
            pull_request(head_branch="codex/x"),
            [trailer_commit(CLAUDE_TRAILER)],
            SignalKind.COMMIT_TRAILER,
        ),
        (
            pull_request(body="Generated with Claude Code", head_branch="codex/x"),
            [],
            SignalKind.DESCRIPTION_PHRASE,
        ),
    ],
    ids=["bot-beats-trailer", "trailer-beats-branch", "phrase-beats-branch"],
)
def test_higher_priority_rule_wins(
    engine: AttributionEngine, pr: PullRequest, commits: list[Commit], expected_kind: SignalKind
) -> None:
    attribution = engine.attribute(pr, commits)

    assert attribution.rule is not None
    assert attribution.rule.kind is expected_kind


def test_two_agents_resolve_by_catalog_order_not_commit_order(engine: AttributionEngine) -> None:
    claude = trailer_commit(CLAUDE_TRAILER)
    codex = trailer_commit("Co-authored-by: Codex <noreply@openai.com>")

    first = engine.attribute(pull_request(), [claude, codex])
    second = engine.attribute(pull_request(), [codex, claude])

    assert first == second
    assert first.agent == "Claude Code"


def test_matching_ignores_case(engine: AttributionEngine) -> None:
    trailered = engine.attribute(
        pull_request(), [trailer_commit("CO-AUTHORED-BY: X <NoReply@Anthropic.COM>")]
    )
    by_login = engine.attribute(pull_request(author="COPILOT"), [])

    assert trailered.agent == "Claude Code"
    assert by_login.agent == "GitHub Copilot coding agent"


@pytest.mark.parametrize(
    ("pr", "commits"),
    [
        (pull_request(), [trailer_commit("Co-authored-by: X <xnoreply@anthropic.com>")]),
        (pull_request(), [commit(message="Mentions noreply@anthropic.com in the text")]),
        (pull_request(head_branch="feature/claude/x"), []),
        (pull_request(author="Copilot-fan"), []),
    ],
    ids=["email-suffix", "email-outside-trailer", "prefix-not-at-start", "login-prefix"],
)
def test_partial_matches_are_human(
    engine: AttributionEngine, pr: PullRequest, commits: list[Commit]
) -> None:
    assert engine.attribute(pr, commits).label is AttributionLabel.HUMAN


def test_custom_label_attributes_to_an_existing_agent_name(
    custom_engine: AttributionEngine,
) -> None:
    attribution = custom_engine.attribute(pull_request(labels=("AI-assisted",)), [commit()])

    assert attribution.agent == "Claude Code"
    assert attribution.rule is not None
    assert attribution.rule.kind is SignalKind.LABEL


def test_builtin_catalog_wins_over_custom(custom_engine: AttributionEngine) -> None:
    attribution = custom_engine.attribute(
        pull_request(author="corp-agent[bot]", head_branch="codex/x"), []
    )

    assert attribution.agent == "OpenAI Codex"
    assert attribution.confidence is Confidence.MEDIUM


def test_custom_trailer_counts_towards_mixed(custom_engine: AttributionEngine) -> None:
    commits = [trailer_commit("Co-authored-by: Bot <agent@corp.example>"), commit()]

    attribution = custom_engine.attribute(pull_request(), commits)

    assert attribution.label is AttributionLabel.MIXED
    assert attribution.agent == "In-house Agent"


@pytest.mark.parametrize(
    "fields",
    [
        {"label": AttributionLabel.AGENT},
        {"label": AttributionLabel.HUMAN, "agent": "Devin"},
    ],
    ids=["agent-without-rule", "human-with-agent"],
)
def test_attribution_rejects_unexplained_labels(fields: dict[str, object]) -> None:
    with pytest.raises(ValueError, match="attribution"):
        Attribution.model_validate(fields)
