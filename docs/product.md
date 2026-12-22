# Product

## One-liner

Open-source, self-hosted analytics for AI coding agents: see how agents vs humans ship code —
merge rate, reverts, rework, CI failures, review load, cost per PR.

## Problem

- AI agents now open a large and fast-growing share of pull requests (GitHub Octoverse 2026:
  40%+ of PRs started by agents in September 2026, up from 17% six months earlier).
- Teams pay for several agents but cannot answer: is agent code merged, reverted, rewritten?
  Which agent works best *in our codebase*? Is review load growing?
- Existing tools: paid engineering-intelligence platforms (LinearB, Swarmia, Jellyfish, DX, Faros)
  are expensive and built for human activity; GitHub's own metrics cover only Copilot;
  Apache DevLake reads AI usage and spend from vendor APIs (Copilot, Cursor, Claude Code, Kiro)
  but does not attribute PRs to agents from the repository or compare outcomes per agent;
  Middleware covers DORA only, with no AI-tool data ([research](research/devlake-middleware.md));
  Faros Community Edition was removed.

## Users

- **Primary:** engineering managers, tech leads, CTOs of teams with 10–300 developers.
- **Operator:** platform/DevOps engineer who deploys it.

## Positioning

Free, self-hosted, agent-agnostic, outcome-focused (reverts/rework, not just activity),
no Jira dependency, no individual rankings, no LLM required.

## v0.1 metrics (per cohort: agent / human / mixed, and per agent)

| Metric | Definition |
| --- | --- |
| Agent PR share | agent PRs / all PRs per week |
| Merge rate | merged / closed PRs |
| Autonomy | merged PRs labelled `agent` / merged `agent` + `mixed` PRs of that agent (`mixed` = agent and human commits; a PR matched only by a label, branch or description counts as `agent`, see [attribution](attribution.md)) |
| Revert within 14 days | merged PRs reverted by a merged PR or a direct push to the default branch within 14 days (`This reverts commit`, `revert-<n>-` branch or `Reverts owner/repo#n` body) / merged PRs whose 14 days have passed |
| Rework within 2 weeks | merged PRs whose changed lines are edited by another merged, non-revert PR within 14 days, or whose files are changed by a direct push or where no diff is known ([ADR-009](adr/009-line-level-rework.md); lock files, Markdown and `docs/` ignored, list extendable or replaceable) / merged PRs whose 14 days have passed |
| CI failure rate | PRs with ≥1 `failure` or `timed_out` check run / all PRs |
| Review time | median open → first review (not by the author; bot reviews count), open → merge |
| Cost per merged PR (optional) | agent tokens (OTel) / merged PRs |

PRs are counted in the week they were opened (Monday, UTC). Definitions live in the ClickHouse
views described in [architecture](architecture.md).

A weekly Slack message (optional) shows share, merge rate and CI failures of the last complete week,
and reverts and rework of the week two weeks earlier, the newest one old enough to have them.

## Non-goals (v0.1)

- Individual developer productivity scores.
- Non-GitHub platforms (GitLab, Azure DevOps, Bitbucket come later via adapters).
- Own UI (Grafana first).
- LLM features.

## Business model (later)

Open-core: OSS self-hosted core (Apache-2.0) → hosted SaaS → enterprise features (SSO, RBAC,
long retention, support). Annual public report "Agent Code Census" as top-of-funnel.
