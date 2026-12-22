# Agent attribution

Goal: label every PR and commit as `agent`, `human` or `mixed`, plus the agent name, using
transparent deterministic rules. Each label stores the rule that matched and a confidence level,
so every number in a dashboard is explainable. v0.1 labels pull requests: `tandemetry attribute`
stores one row per pull request in the ClickHouse table `pull_request_attributions` (see
[architecture](architecture.md)).

## Rules (evaluated in priority order, first match wins)

| # | Signal | Example | Confidence |
| --- | --- | --- | --- |
| 1 | PR author is a known agent bot account | Copilot coding agent, Devin bot | high |
| 2 | An agent commit in the PR (see below) | `Co-Authored-By: Claude <noreply@anthropic.com>` | high |
| 3 | Signature in PR description | "Generated with Claude Code" | medium |
| 4 | Branch prefix, then label | `codex/…`, `ai-generated` | medium |
| 5 | Custom rules (YAML, per deployment) | company conventions | as rules 1–4 |
| 6 | Otherwise | — | none |

The engine is `src/tandemetry/attribution/engine.py`. It takes the latest PR snapshot and all of
its commits, and returns the label, the agent, the matched signal and its confidence. A `human`
result has no agent, signal or confidence.

### Agent commits and `mixed`

- A commit is an **agent commit** when its author email or the email of any `Co-Authored-By:`
  trailer equals a `commit_trailer` signal, or its author login equals a `bot_account` signal.
  Every other commit is human.
- A PR is `mixed` when a rule matched and it has at least one agent commit and at least one human
  commit. A PR matched only by PR-level signals (description, branch, label) with no agent commits
  is `agent`: without commit-level evidence a mix would be a guess.
- One agent per PR. When several agents match the same rule, the first in catalog order wins, so
  the result does not depend on commit order.

### Matching

All comparisons ignore case.

- `bot_account`: exact login. `Copilot` and `copilot-swe-agent[bot]` are separate entries because
  the login differs by API; no generic `[bot]` heuristic (it would catch Dependabot and Renovate).
- `commit_trailer`: exact email inside `<…>` of a `Co-Authored-By:` line or the commit author
  email; the display name is ignored, so new model names need no catalog change.
- `description_phrase`: substring of the PR body after reducing markdown links `[text](url)` to
  `text` and collapsing whitespace, so `🤖 Generated with [Claude Code](https://…)` matches.
- `branch_prefix`: the head branch starts with the value (`feature/claude/x` does not match).
- `label`: exact label name.

### Custom rules

For now custom rules are one file per deployment, applied to every installation and repository;
rules per installation in PostgreSQL are future work. Set
`TANDEMETRY_ATTRIBUTION__CUSTOM_CATALOG` to a YAML file with the same schema as the built-in
catalog. It is evaluated after the built-in catalog has gone through every rule, so a built-in
match always wins. Confidence is fixed per signal kind here too. A custom catalog may reuse a
built-in agent name to add company signals to that agent.

## Signatures catalog

Known signatures live in `src/tandemetry/attribution/signatures.yaml` (open for community
contributions). The initial catalog was built from agent PRs in 22 popular public repos; method
and findings are in [research/signatures.md](research/signatures.md).

Each agent lists `signals` of a `kind` (`bot_account`, `commit_trailer`, `description_phrase`,
`branch_prefix`, `label`), a `value` and a `confidence`. The confidence is fixed per kind by the
rules table above (bot account and trailer: high; the rest: medium) and the loader rejects
entries that disagree; `src/tandemetry/attribution/catalog.py` is the source of truth.
Trailers are matched by their stable email, not the display name. To contribute, add a signal
you observed in real PRs and include example PR URLs in the pull request.

## Known limitations

- IDE agents that leave no trace are counted as `human` → report an honest "unknown/human" cohort.
- Recommend teams adopt git trailers for agent commits to improve accuracy.
- A human "Update branch" merge commit or a human fix-up on an agent PR makes it `mixed`; commit
  payloads do not yet say whether a commit is a merge.
- Every commit a pull request ever had counts, also one removed by an amend and force-push. Amending a
  commit only to add the agent's trailer therefore gives `mixed` instead of `agent`. Backfill sees
  only the final commits, so it can label the same pull request differently;
  running one does not remove a commit already stored.
- Medium signals (branch prefix, description phrase) can be copied by humans.
