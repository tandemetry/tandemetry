# Development process (AI-assisted SDLC)

Tandemetry is built by one maintainer working with AI coding agents (Claude Code).
The process keeps the human accountable for every decision and every merged line,
and keeps agent work visible and reviewable.

## Principles

1. **Docs are the source of truth.** `CLAUDE.md`, `docs/` and ADRs are read by humans and
   agents alike. If it is not written down, the agent does not know it.
2. **Plan before code.** Non-trivial work starts with a written plan the maintainer approves.
3. **Smallest complete change.** One issue → one small PR (ponytail).
4. **Independent review.** The reviewer did not write the code.
5. **The human merges.** Agents never merge, force-push or touch `main` directly.
6. **No merge without understanding.** The maintainer must be able to explain every line.
7. **Agent work is attributed.** Agent-assisted commits keep the `Co-Authored-By` trailer —
   which is also the data Tandemetry itself analyses (we dogfood on our own repo).

## Workflow

```mermaid
flowchart LR
  I[Issue<br/>acceptance criteria] --> P[planner agent<br/>plan as issue comment]
  P --> A{Maintainer<br/>approves?}
  A -- no --> P
  A -- yes --> B[branch feat/…]
  B --> D[Implement<br/>ponytail + tests]
  D --> R[reviewer agent<br/>ponytail-review]
  R -- fix --> D
  R -- ship --> PR[Pull request]
  PR --> CI[CI: ruff · mypy · pytest · gitleaks<br/>pip-audit · Trivy · CodeQL]
  CI --> M[Maintainer<br/>squash merge]
```

Run the whole cycle with one command: **`/task <what to do>`** or **`/task #<issue>`**.
It creates the issue if needed, calls the agents and stops twice for the maintainer:
after the plan, and before commit/push/PR. The table shows what happens underneath
(and how to run any step by hand).

| Step | Who | How |
| --- | --- | --- |
| 1. Issue | maintainer | GitHub issue with acceptance criteria, in a milestone |
| 2. Plan | `planner` agent | `Use the planner agent to plan issue #N` → paste plan as issue comment |
| 3. Approve | maintainer | edit/approve the plan; do the listed maintainer actions |
| 4. Branch | maintainer | `git switch -c feat/<short-name>` |
| 5. Implement | maintainer + agent | ponytail mode; tests with every non-trivial change |
| 6. Review | `reviewer` agent | `Use the reviewer agent on this branch` → fix Must/Should findings |
| 7. PR | maintainer | `gh pr create`; template checklist; `Closes #N` |
| 8. CI | GitHub Actions | every required check must pass: ruff, mypy, pytest, gitleaks, pip-audit, Trivy, and the CodeQL code-scanning rule |
| 9. Merge | maintainer | squash merge; branch auto-deleted |

## Explain mode

Agents write the code. Part of the goal of this project is hands-on experience with Kafka,
ClickHouse, Kubernetes, KEDA and OpenTelemetry, so whenever a change touches one of them the
agent adds an **Explain** section:

- **What** was configured and **why** (link to the ADR if relevant)
- **How it works** in plain words (e.g. partitions, consumer groups, materialized views)
- **How to verify** locally — exact commands and expected output
- **Pitfalls** worth knowing

And a **Maintainer actions** list for anything the agent cannot or must not do itself
(GitHub UI settings, accounts and tokens, installing local tools).

## Skills: when to use

| Skill | When |
| --- | --- |
| `/task` | every task — the default entry point |
| `/ponytail [lite\|full\|ultra]` | ad-hoc coding outside `/task`; on by default inside it |
| `/ponytail-review` | quick self-check of a diff; the `reviewer` agent uses it before each PR |
| `/ponytail-audit` | end of each milestone → `docs/audits/YYYY-MM-DD.md` |
| `/new-adr <title>` | an architectural decision is made or changed |

## Quality gates

| Gate | When |
| --- | --- |
| Plan approved | before code |
| `reviewer` verdict "Ship" | before PR |
| CI green (required status checks) | before merge |
| `ponytail-audit` report in `docs/audits/` | end of each milestone |
| New ADR (`/new-adr`) | when an architectural decision changes |

## Conventions

- Branches: `feat/`, `fix/`, `docs/`, `chore/`, `refactor/`, `test/`.
- Commits and PR titles: Conventional Commits (`feat: …`, `fix: …`).
- Releases: tags `vX.Y.Z` on `main` (trunk-based, no long-lived branches).
- Agent permissions: `.claude/settings.json` (shared), `.claude/settings.local.json` (personal).

## Dependencies and pinned inputs

Every build input is pinned to an immutable reference ([ADR-015](adr/015-supply-chain.md)), and
`tests/deploy/test_workflows.py` fails a change that adds an unpinned one:

- Actions: `owner/repo@<commit SHA> # vX.Y.Z`. Resolve a new one with
  `gh api repos/<owner>/<repo>/commits/<tag> --jq .sha`, and keep the version comment.
- Checkouts: `persist-credentials: false`. Workflows start from `permissions: {}` or read-only;
  a write scope goes on the one job that needs it, and the test lists every such grant.
- Images in a Dockerfile: `tag@sha256:<digest>`, a helper image in its own `FROM … AS` stage.
  Resolve the digest with `docker buildx imagetools inspect <image:tag> --format '{{json .Manifest.Digest}}'`.
- uv: `required-version` in `pyproject.toml`. `uv` refuses to run with another version locally,
  `setup-uv` installs exactly it in CI, and the `uv` image in the `Dockerfile` carries the same tag.
  Bump all three in one change (`uv self update <version>` locally).
- pre-commit hooks: `rev: <commit SHA>  # frozen: vX.Y.Z`; refresh with `pre-commit autoupdate --freeze`.
- Dependabot opens weekly grouped pull requests for `uv`, Actions, Dockerfile images and
  pre-commit hooks, never for a release younger than seven days, and never a new Python minor
  version for the image (that is a deliberate change of `requires-python`, CI and the image). Review
  and merge them like any change; security updates arrive at once.
- Container tools that CI runs with `docker run` (Helm, kubeconform, Trivy) are pinned by digest
  and bumped by hand, as gitleaks is pinned by its checksum; `tests/deploy/helm_tools.py` uses the
  same Helm image.

## When a vulnerability scan fails

New advisories appear daily, so `audit` or `image` can fail on a change that did not cause it.
Fix it in a separate pull request and rebase the blocked one:

1. **Fix it.** For a Python package: `uv lock --upgrade-package <name>`. For a package of the base
   image: move the `python` digest in the `Dockerfile` to the current one. A package the service
   does not need is removed instead, as `pip` is from the final image.
2. **No usable fix yet:** open an issue with the reason, then accept the finding for a limited time.
   - `image`: add `CVE-… exp:YYYY-MM-DD` to `.trivyignore`, at most 90 days ahead, under a comment
     with the reason and the issue link. Trivy reports the finding again after that date.
   - `audit`: add `--ignore-vuln <ID>` to the `pip-audit` step in `ci.yml`. It does not expire, so
     the issue carries the date by which it is removed.

`image` fails only on HIGH or CRITICAL findings that have a fix. `audit` fails on every known
vulnerability in the packages `uv.lock` installs on Linux, development tools included. CodeQL and
Scorecard findings appear under **Security → Code scanning**. The `analyze` jobs stay green when
CodeQL finds something: the ruleset's "Require code scanning results" rule is what blocks the merge.
Scorecard runs only on `main` and never blocks a pull request.
