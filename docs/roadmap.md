# Roadmap

## Week 1 (Nov 1–7): validation & skeleton
- [x] Collect agent PRs from 22 popular repos via GitHub API; signatures catalog (#9)
- [x] Project skeleton: uv, ruff, mypy, pytest, pre-commit (gitleaks), CI (#6)
- [x] Docker compose: Kafka (KRaft), ClickHouse, PostgreSQL (#12)
- [x] README with product promise and dashboard mockup
- [x] Publish `tandemetry` 0.0.1 to PyPI (minimal working CLI) (#15)

## Week 2 (Nov 8–14): ingestion
- [x] Unified event model (#18)
- Open items moved to weeks 3–4.

## Week 3 (Nov 15–21): event pipeline
- [x] Kafka producer; ClickHouse consumer (#20: #21 ClickHouse store, #22 publisher, #23 consumer)
- [x] ADR-004 (ClickHouse schema migrations): Accepted (#32)

## Week 4 (Nov 22–28): ingestion
- [x] GitHub App manifest (read-only) + webhook receiver with signature verification, normalizer
  with GitHub API client (`raw.github` → `events.normalized`) (#28); live-checked on this repository
- [x] Backfill via GitHub API with rate-limit handling, resumable via `--since` (#31: #32, #33);
  live-checked on this repository (23 PRs, re-runs add no duplicates)
- [x] Dockerfile and application services in `deploy/docker-compose.yml` (profile `app`) (#38)
- [x] Apache DevLake and Middleware: document gaps for agent analytics from their docs
  (closes the Nov 7 kill/continue criterion) (#40)

## Week 5 (Dec 6–12, shifted one week): core
- [x] Attribution engine with YAML rules + tests on real PRs (#42)
- [x] Attribution wired into the pipeline: `tandemetry attribute` → ClickHouse (#44, #45)
- [x] v0.1 metrics as ClickHouse views: share, merge rate, autonomy, CI failures, review time (#48)
- [x] Revert and rework detection (#50); lock files and changelogs ignored in rework (#53); direct pushes to the default branch (#52)
- [x] Metrics API: cohorts and agents endpoints behind a bearer token, ADR-007 accepted (#57, #58)
- [x] Milestone audit ([2026-12-12](audits/2026-12-12.md)): CI failures of every commit in backfill, docs ignored in rework

## Week 6 (Dec 13–19): showcase & infra
- [x] Grafana dashboards: agents vs humans, agent comparison, read-only ClickHouse user (#72, #78, #79)
- [x] Metrics API and views: per-repository breakdown, cohort and agent views merged with `GROUPING SETS` (#59)
- [x] Line-level rework from diff hunks (#67, [ADR-009](adr/009-line-level-rework.md)); custom ignore list can replace the built-in one
- [x] OpenTelemetry in the service, Prometheus metrics (#73)
- [x] Helm chart, k3d, KEDA on consumer lag (#74)
- [x] Weekly Slack report (#75, [ADR-017](adr/017-weekly-slack-report.md))
- [x] Milestone audit ([2026-12-22](audits/2026-12-22.md)): workers survive old commits, renames,
  odd GitHub answers and store outages

### Security baseline (week 6)
Goal: no gaps a SOC 2 or ISO 27001 audit of a self-hosting team would find in the product.
- [x] Per-consumer API keys with scopes, expiry and revocation; webhook replay protection (#61, [ADR-008](adr/008-api-keys.md))
- [x] API audit log, rate limiting, security headers, auth-failure alerts (#62, [ADR-011](adr/011-api-rate-limiting.md))
- [x] [`SECURITY.md`](../SECURITY.md), [threat model, SOC 2 control mapping, data inventory](security.md) and event retention (#63, [ADR-016](adr/016-event-retention.md))
- [x] Supply chain: dependency and image scanning, SBOM, signed images, pinned actions (#64, [ADR-015](adr/015-supply-chain.md))
- [x] Hardened runtime: TLS, least-privilege credentials, Pod Security, NetworkPolicies (#65)
- [x] API rate limits shared by several `serve` replicas in Redis (#82, [ADR-018](adr/018-shared-rate-limit-state.md))
- [x] Dead-letter topics for records that cannot be processed, and their replay (#106, [ADR-019](adr/019-dead-letter-topics.md))
- [x] `normalize` and `backfill` confirm the GitHub App at startup (#107)
- [x] `serve` in compose gets only the webhook secret, not the GitHub App key (#120)
- [x] Audit records for creating and revoking API keys (#121, [ADR-020](adr/020-api-key-audit.md))
- [ ] Optional `PrometheusRule` with the alert rules in the chart (#122)
- [ ] Alert when GitHub stays unavailable to `normalize` (#129)
- [ ] Redis burst test independent of elapsed time (#131)

## Dec 20–31: launch
- [ ] Public report "Agent Code Census" on OSS repos
- [ ] Public demo; Show HN, Reddit, LinkedIn; architecture blog post
- [ ] First 5 teams installing it

## After January 2027 (only with traction)
GitLab → Azure DevOps → Bitbucket adapters; own UI; optional LLM features (BYOK); hosted version.

## Kill / continue criteria
| Date | Continue if | Otherwise | Outcome |
| --- | --- | --- | --- |
| Nov 7 | DevLake/Middleware lack agent attribution; signatures found in real PRs | refocus or fallback idea | Continue (2026-11-27, [research](research/devlake-middleware.md)) |
| Dec 31 | report published, measurable reaction | rethink positioning |  |
| Jan 31, 2027 | 5+ teams installed or 3+ issues from strangers | finish as portfolio case |  |
