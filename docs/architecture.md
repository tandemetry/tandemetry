# Architecture (v0.1)

Every event flows through Kafka; the attribution engine decides agent vs human; ClickHouse
computes cohort metrics; Grafana and the API read from ClickHouse.

Implemented so far: GitHub ingestion (webhook → `raw.github` → normalizer with the GitHub API →
`events.normalized`), the unified event model and the ClickHouse writer (`events.normalized` →
`events`), the attribution worker (`events.normalized` → `pull_request_attributions`), the metric
views, the Metrics API and the weekly Slack report. The rest of the diagram is the v0.1 target; progress is
tracked in the [roadmap](roadmap.md).

```mermaid
flowchart TB
  GH[GitHub<br/>webhooks · REST API] --> WH[Webhook API<br/>tandemetry serve, signature check]
  GH --> BF[Backfill worker<br/>history via GitHub API]
  AG[Coding agents<br/>OTel telemetry, optional] --> OC[OTel Collector]
  WH --> K[(Kafka<br/>raw + normalized events)]
  K --> NZ[GitHub normalizer<br/>tandemetry normalize]
  NZ -- files, commits --> GH
  NZ --> K
  BF --> K
  OC --> K
  PG[(PostgreSQL<br/>orgs, repos)] --> AT[Attribution worker<br/>tandemetry attribute, YAML rules]
  K --> AT
  CH -- PR history --> AT
  K --> CW[ClickHouse writer<br/>tandemetry consume]
  CW --> CH[(ClickHouse<br/>events + metric views)]
  AT --> CH
  CH --> API[Metrics API<br/>FastAPI]
  CH --> GF[Grafana dashboards]
  API --> SL[Slack weekly report]
  KEDA[KEDA] -. scales consumers by lag .-> K
```

## Components

| Component | Responsibility |
| --- | --- |
| Webhook API | `tandemetry serve`: verifies the HMAC signature, publishes supported deliveries unchanged to `raw.github` |
| GitHub normalizer | `tandemetry normalize`: `raw.github` → events, fetching files and commits from the GitHub API → `events.normalized` |
| Backfill worker | Pulls history (PRs, commits, reviews, check runs) respecting rate limits; resumable |
| Kafka | Topics `raw.github`, `events.normalized` and a dead-letter topic for each ([ADR-019](adr/019-dead-letter-topics.md)), created up front and never auto-created: every client checks at start that its topic exists; replay for re-attribution |
| Attribution worker | `tandemetry attribute`: `events.normalized` → rules (`docs/attribution.md`) → `pull_request_attributions`; custom rules from `TANDEMETRY_ATTRIBUTION__CUSTOM_CATALOG` |
| ClickHouse writer | `tandemetry consume`: `events.normalized` → `events`, commit after insert |
| ClickHouse | `events` table (deduplicated by `event_id`), attributions and metric views ([ADR-005](adr/005-metrics-as-read-time-views.md)) |
| PostgreSQL | API keys (id, name, scopes, expiry, revocation, SHA-256 of the secret only; [ADR-008](adr/008-api-keys.md)), an append-only record of who created and revoked them ([ADR-020](adr/020-api-key-audit.md)), SHA-256 of received webhook bodies for replay protection, migrated by Alembic from `tandemetry migrate` (forward-only, expand/contract, [ADR-012](adr/012-postgres-migrations.md)); installations, repositories and per-installation settings: future |
| Metrics API | `tandemetry serve` with per-consumer API keys in PostgreSQL: `GET /api/v1/metrics/cohorts` and `/agents` ([ADR-008](adr/008-api-keys.md)); feeds Slack report |
| Slack report | `tandemetry report slack`: reads the Metrics API with its own key and posts last week's cohort and agent totals once to an incoming webhook; one-shot, off by default, a CronJob in the chart ([ADR-017](adr/017-weekly-slack-report.md)) |
| Redis (optional) | One timestamp per client address or API key, so several `serve` replicas share the API rate limits; seconds-lived, nothing to back up ([ADR-018](adr/018-shared-rate-limit-state.md)) |
| Dashboards | Grafana with the ClickHouse plugin built into a pinned image and three provisioned dashboards: "Agents vs humans" (per cohort) and "Agent comparison" (per agent), filterable by repository, and "Tandemetry health" on Prometheus (workers, throughput, lag, API, GitHub, alerts); reads `weekly_metrics` and `weekly_outcomes` as the ClickHouse user `grafana` (`SELECT` only, `readonly = 2`, capped query time, memory and rows); no outbound calls |
| Observability | Prometheus metrics on an opt-in ops port per long-running command, from a private registry per process: batches, records accepted and rejected, consumer lag per partition (dashboards only; KEDA reads lag from the broker), HTTP requests by route template and status, refused credentials (401/403) by route, rate-limited requests (429) by route and tier, webhook replays and delivery-ledger failures, GitHub API calls by status and rate-limit waits, Kafka publishes by topic and outcome, process CPU and memory (Linux), scraped by Prometheus and shown in Grafana, with alert rules for stopped, stalled or slow workers, rejected records, spikes of 401/403 and 429 and a failing delivery ledger or rate limit store; OpenTelemetry traces through an injected tracer, exported over OTLP/HTTP only when an endpoint is set: one trace per webhook delivery from `serve` through `raw.github` to `normalize` and its events, one trace per `consume`/`attribute` batch linked to the trace of every record, the W3C `traceparent` in Kafka record headers, FastAPI's own telemetry off, stored in Tempo and shown in Grafana ([ADR-010](adr/010-observability.md)) |

## Unified event model

All platforms map into one domain model (future GitLab/Azure DevOps adapters produce the same),
defined in `src/tandemetry/events/` (the source of truth). An `Event` envelope carries `event_id`,
`source` (platform, e.g. `github`, the same for webhooks and backfill), `repo_id` (the platform's
numeric repository id), `repo` (`owner/name`), `occurred_at` and a `payload` discriminated by
`type`:

| `type` | Fields | Natural key |
| --- | --- | --- |
| `pull_request` | number, action (opened/edited/closed/reopened), author, body, head branch, labels | number + action |
| `commit` | sha, pull request, author login and email, message (for trailers) | sha + pull request |
| `review` | review id, pull request, reviewer | review id |
| `check_run` | check run id, name, head sha, conclusion | check run id |
| `merge` | pull request, merge commit sha, changed files (path, additions, deletions, changed line ranges; ADR-009) | pull request |
| `push` | head sha, commits added to the default branch (sha, message, changed paths) | head sha |

Events are immutable and reject unknown fields. The wire format is the envelope as JSON.

**`event_id`** = `uuid5(namespace, "source|repo_id|type|natural_key|occurred_at_utc_iso")`, where the
namespace is `uuid5(NAMESPACE_URL, "https://github.com/tandemetry/tandemetry/events/v1")`. The same
fact always gets the same id, so consumers deduplicate Kafka redeliveries, replays and
webhook/backfill overlaps by `event_id`. Deserialization rejects an id that does not match the
fact, so changing the recipe means bumping the namespace version and re-deriving stored events.

**Stream.** A message on `events.normalized` has the `repo_id` as its key (decimal UTF-8
string), so a repository's events share a partition and keep their order (ADR-001), and the
`Event` JSON as its value; consumers validate it, which rejects an `event_id` that does not match
the fact. Producers use `acks=all` with the idempotent producer, which removes duplicates from
retries within one producer session only. Delivery is at-least-once: restarts, replays and
webhook/backfill overlap produce duplicates, and sinks remove them by `event_id`.

**Storage.** `tandemetry migrate` applies `src/tandemetry/storage/clickhouse_migrations/` (one
idempotent DDL statement per file, in name order; see [ADR-004](adr/004-clickhouse-schema-migrations.md)). The `events` table is a `ReplacingMergeTree`
ordered by `(repo_id, type, occurred_at, event_id)`; since `event_id` is derived from those fields,
a redelivered event has the same sorting key and collapses into one row. Collapsing happens on
background merges, so exact reads use `FINAL` (or `argMax`), and metric views must aggregate in
a duplicate-safe way (`min`, `max`, `uniqExact(event_id)`) rather than plain `count()`/`sum()`
over events. Events are kept forever unless `TANDEMETRY_RETENTION__EVENTS_DAYS` (90 to 3650) is set;
`migrate` then keeps the table's TTL on `occurred_at` equal to it, and expired events leave the
metrics too ([ADR-016](adr/016-event-retention.md)).

`pull_request_attributions` holds one logical row per pull request: a `ReplacingMergeTree` with
`attributed_at` as its version, ordered by `(repo_id, pull_request)`, so re-attributing a pull
request inserts a row that replaces the older one on merge; read it with `FINAL`. `agent`, the
rule columns and `confidence` are `NULL` for human work. The attribution worker reads a pull
request's history from `events` without `FINAL`: `argMax(payload, (occurred_at, ingested_at))` picks the latest
snapshot (by platform time, then arrival for same-second ties) and `LIMIT 1 BY` the commit `sha` drops duplicate
commit events.

**Consumer.** `tandemetry consume` reads `events.normalized` in the consumer group
`tandemetry-clickhouse` (`auto_offset_reset=earliest` for a new group), writes each batch to
`events` in one insert and commits offsets only after the insert succeeds; a batch must finish within
`TANDEMETRY_KAFKA__MAX_POLL_INTERVAL_MS` (5 minutes, also used by `attribute`). A message that is not a
valid `Event` is logged (topic, partition, offset; never the payload), kept in
`events.normalized.dlq` and committed with its batch ([ADR-019](adr/019-dead-letter-topics.md)). A failed insert or commit stops the process without committing, so the batch is
delivered again and deduplicated as described above. The insert lifts ClickHouse's limit of 100
partitions (months) per insert, because a pull request can bring in commits of any age. A batch the
sink always rejects stops the consumer until the cause is fixed: from the client it looks like an outage.

**Attribution worker.** `tandemetry attribute` reads `events.normalized` in its own consumer group
`tandemetry-attribution`, so a broken catalog or a slow history query never stops event storage,
and each consumer has its own lag. For each batch it first writes the events to `events` (the
same idempotent insert as `consume`), then re-attributes every pull request a `pull_request` or
`commit` event touches, from the pull request's full history in `events`, and inserts one row per
pull request into `pull_request_attributions`; offsets are committed after that insert. Writing
the batch first makes the history complete whatever the lag of `consume`: a commit that arrives
after its pull request re-attributes it, and a pull request whose commits arrived first finds them
stored. A pull request with no `pull_request` event yet is skipped until one arrives. Because every
attribution is computed from the full current history, the newest `attributed_at` is always the
best answer, which makes it a safe version for the table. The version is the worker's wall clock,
so worker hosts need NTP: after a partition moves to a host whose clock is behind, its newer row
could lose to an older one. Every event is inserted into `events` by both `consume` and
`attribute`, which doubles insert volume until merges collapse the duplicates; metric views must
already tolerate duplicates (see Storage).

Results go straight to ClickHouse: nothing else reads attributions, so they have no topic of
their own. Re-attribution after a rule change is a
replay of `tandemetry-attribution` alone (see [deploy/README.md](../deploy/README.md)); it covers
what Kafka still retains (7 days by default), so older history needs a backfill or a future
command that re-attributes from ClickHouse.

**`occurred_at`** is the platform's timestamp of the fact (PR `created_at`/`closed_at`, git
committer date, review `submitted_at`, check `completed_at`, PR `merged_at`), never the time Tandemetry received it. Every mapper
must pick the same timestamp for the same fact, or ids diverge.
`edited` and `reopened` have no dedicated timestamp: they use the webhook's `updated_at` and come
from webhooks only; backfill emits `opened` and `closed`.

**`repo_id`**, not the name, is part of the identity: renaming or transferring a repository keeps
its id, so facts stay deduplicated across renames and name case does not matter. `repo` is a label
holding the `full_name` at the time of the event.

Check runs link to pull requests through `head_sha` → `commit.sha` → `commit.pull_request`.

**Metrics.** Metrics are plain views computed at read time
([ADR-005](adr/005-metrics-as-read-time-views.md)); their migrations use `CREATE OR REPLACE VIEW`,
which is idempotent, so view files are edited in place and renumbered when a table they read
must be created first ([ADR-006](adr/006-view-migrations-and-config-sync.md)). `pull_request_facts` has one row per
attributed pull request with an `opened` event: cohort, agent, opened, closed (last `closed` after
the last `reopened`, or the merge), merged, first review by someone other than the author, and whether any of
its commits has a `failure` or `timed_out` check run. It aggregates `events` only with `min`,
`max` and sets, so duplicate events change nothing, and joins `pull_request_attributions FINAL`,
so the newest attribution wins. `weekly_metrics` buckets pull requests by the Monday (UTC) of the
week they were opened, so recent weeks fill in as pull requests close, and computes every week four
ways in one `GROUP BY GROUPING SETS` pass: per cohort (`agent`/`human`/`mixed`) and per agent (the
`agent` and `mixed` pull requests naming it, with autonomy = share of merged ones labelled `agent`),
each over all repositories and per repository. Two columns name the row kind, set by `grouping()`
with `force_grouping_standard_compatibility = 1` pinned in the view: `scope` is `all` or
`repository`, `breakdown` is `cohort` or `agent`. Keys outside a row's grouping hold their type's
default (`repo_id` 0 and `repo` empty in `all` rows, `cohort` empty in agent rows, `agent` null
in cohort rows), so readers filter on `scope` and `breakdown`, never on those defaults. `pr_share`
divides by the pull requests of the same week, scope, repository and breakdown: cohort shares add
up to 1, agent shares to 1 minus the human ones; `mixed`, `merged_autonomously` and `autonomy` are
meant for agent rows. `repo` is the name of the repository's most recent attribution, the same in
every week, so a renamed repository stays one series; group by `repo_id` all the same.
`group_by_use_nulls = 0` is pinned too, since the readers join on the default keys. The
view exposes no authors or reviewers; a repository is the finest grouping, though in a
one-person repository its rows describe that person. Pull requests not attributed yet are
left out until the worker catches up. Backfill reads the check runs of every commit still on a
pull request (up to the 250 the API lists), so failures on earlier pushes count as with webhooks;
commits dropped by a force-push are seen only by webhooks.

**Outcomes.** `pull_request_outcomes` adds to every merged pull request in `pull_request_facts`
when it was reverted and when it was reworked within 14 days of its merge. A merged pull request R
reverts P (in the same repository, R ≠ P) when a commit of R says `This reverts commit <sha>` and
the sha is P's merge commit or one of P's commits, when R's head branch is `revert-<P>-…`, or when
a line of R's body is `Reverts <owner>/<repo>#<P>` naming R's own repository; these are the
messages, branches and bodies that GitHub's revert button and `git revert` write. P counts as
reverted when such an R merges within 14 days after P. P counts as reworked when another merged
pull request that is not a revert edits lines P changed within 14 days after P's merge
([ADR-009](adr/009-line-level-rework.md)): merge events keep per file the `old_ranges` and
`new_ranges` parsed from GitHub's diff, and a later change's `old_ranges` must overlap P's
`new_ranges` on the same path. Where either side has no ranges (events stored before ADR-009,
binary or very large files without a patch, malformed patches, direct pushes) any change to the
file counts; a pure rename has empty ranges and neither reworks nor is reworked. Of several stored versions of
a merge the newest `ingested_at` is read. Rework is found with a frame over each file path sorted
by merge time (`groupArrayIf … OVER (PARTITION BY repo_id, path ORDER BY … RANGE BETWEEN 1
FOLLOWING AND 1209600000 FOLLOWING)`, 14 days in milliseconds), which collects the later non-revert
changes of the file; the earliest overlapping one is the rework time. A change that does not
overlap does not hide a later one that does. The frame costs the changes of a file within 14 days
per row, and ignored paths such as `uv.lock` are dropped before it.
Merges in the same millisecond do not rework each other, and a revert must merge after P.
Revert and reworking pull requests need neither an attribution nor an `opened` event. `weekly_outcomes`
has the same grouping sets, `scope` and `breakdown` as `weekly_metrics`; reverts and rework are
matched within one repository, so a repository's rows count only its own. Its rates divide by
`settled`, the merged pull requests whose 14 days have passed, so recent weeks do not look clean
early. Direct pushes count too. A commit of a `push` event is direct unless it is a commit or merge
commit of a pull request, or it arrived in a push whose head is some pull request's merge commit:
GitHub sets `merge_commit_sha` to the merge, squash or last rebased commit, which is the head of
the push that lands the pull request (in a merge queue push, the head is the last pull request's),
so this also excludes the rewritten commits of a rebase merge. A direct commit saying `This reverts commit <sha>` of P's merge commit or of one of
P's commits reverts P at the time of its push, and a direct commit that reverts no pull request
and changes one of P's files reworks P, with the same 14-day rules; a commit in several pushes counts
at its first. Limits: direct commits pushed together with a locally made merge commit at the head
are taken for pull request commits; a pull request whose `merge` event is missing (not backfilled) makes its
push look direct; reverting one rewritten commit of a rebase-merged pull request links to no pull
request; history removed by a force-push is not seen; a `revert-<n>-…` branch name or shared
commits of stacked pull requests can link a revert wrongly; only the first `This reverts commit`
of a message and the first `Reverts` line of a body count. Each read
parses the `events` JSON several times (ClickHouse inlines CTEs); a refreshable materialized view
is the next step when that gets slow (ADR-005).

**Rework ignore list.** Changes to lock files, Markdown files (changelogs included), `docs/`
directories and other paths that almost every pull request touches never count as rework. The built-in list is
`src/tandemetry/metrics/rework_ignored_paths.yaml`; `TANDEMETRY_REWORK__CUSTOM_IGNORED_PATHS`
names a YAML file with more paths (`paths: [...]`), which extends the list, or replaces it with
`TANDEMETRY_REWORK__REPLACE_BUILT_IN_IGNORES=true` (for Markdown-first repositories). Patterns are a
gitignore subset: without a `/` a pattern matches the file name at any depth (`uv.lock`, `*.pb.go`),
with a `/` it is rooted at the repository (`gen/**`, `/VERSION`), and a trailing `/` means
everything under that directory (`vendor/`); `*`, `?` and a `**` inside a name stay within one
directory, `**/` and `/**` cross directories; character classes, `!`, `\`, surrounding spaces and
patterns of wildcards only are rejected. `tandemetry
migrate` validates the list before connecting, compiles it into one anchored RE2 pattern and
inserts it into `rework_ignored_paths`; `pull_request_outcomes` reads the newest row and drops
matching paths before the rework window. An empty table ignores
nothing. Editing the file takes effect on the next `migrate`; no replay is needed
([ADR-006](adr/006-view-migrations-and-config-sync.md)).

**Metrics API.** `tandemetry serve` serves the metrics read-only on the webhook listener and
requires `Authorization: Bearer tdm_<id>_<secret>` on every metrics route: a per-consumer API key
with the `metrics:read` scope ([ADR-008](adr/008-api-keys.md)). The domain (`auth/api_keys.py`)
parses the key, reads its row by id through the `ApiKeyStore` port, compares SHA-256 digests in
constant time and checks expiry and revocation on every request, without a cache; it writes
`last_used_at` only when the stored one is a minute old or more, and the PostgreSQL adapter
repeats that condition in its `UPDATE`, so concurrent requests do not each write. `GET /api/v1/metrics/cohorts?from=&to=&repo=` returns
one flat row per week and cohort: the cohort rows of `weekly_metrics` left-joined with those of
`weekly_outcomes` on week, scope, repository and cohort, so a week without merges has zero `settled`, `reverted` and `reworked` and
`null` rates. `from` and `to` are optional ISO dates snapped to their Monday and echoed back; the
default is the last `TANDEMETRY_API__METRICS_DEFAULT_WEEKS` (12) weeks up to `to`, or
up to today (UTC) without it. Weeks
without pull requests are left out, not zero-filled. Without `repo` the rows cover all
repositories; `repo=owner/name` reads one repository, found by any name it has carried
(case ignored, the most recently attributed one if a name was reused), and echoes it back; an
unknown name gives no weeks, a malformed one 422. The schema is at `/api/v1/openapi.json`,
behind a key too; there is no Swagger UI. Answers: 401 without an active key, 403 for a
key without `metrics:read`, 422 for a malformed date or `from` after `to`, 503 when PostgreSQL or
ClickHouse fails.
The domain (`metrics/report.py`) defines the rows and the `MetricsReader` port, the ClickHouse
adapter (`storage/clickhouse_metrics.py`) runs one parameterised query per request, and the router
(`api/metrics.py`) only validates and maps errors. No response carries per-developer data. Every
request recomputes the views (ADR-005). `GET /api/v1/metrics/agents?from=&to=` has the same range
rules, `repo` filter, auth and answers and returns one row per week and agent: the agent rows of
`weekly_metrics` left-joined with those of `weekly_outcomes` on week, scope, repository and agent. A row covers the `agent` and `mixed`
pull requests that name the agent; `pr_share` is the agent's share of all pull requests that week,
`mixed` counts the co-authored ones and `autonomy` is `merged_autonomously / merged`. The outcome
view's own `merged` column is not selected, so `merged` always means the metrics view's count.

## GitHub ingestion

```
GitHub ─POST /webhooks/github─► serve ─► raw.github ─► normalize ─► events.normalized
         401 bad signature       202 after Kafka ack      │ GitHub REST API (read-only)
         204 unsupported event   key: repository id       │ files on merge, commits on push
         400 malformed body                               ▼
         202 replay: not published (body SHA-256 seen within 24 h, PostgreSQL)
```

**Receiver** (`tandemetry serve`, `POST /webhooks/github`, `GET /healthz`). It checks
`X-Hub-Signature-256` (HMAC-SHA256 of the raw body, constant-time compare) before parsing
anything. Events other than `pull_request`, `pull_request_review`, `check_run` and `push` (e.g. `ping`)
get 204. A supported delivery is published to `raw.github` as `RawWebhook` (delivery id, event
name, repository id, body unchanged), keyed by repository id; every action is kept, so the raw
topic can be re-normalized after a mapper change. GitHub gets 202 only after Kafka acknowledged
the message (`acks=all`), so an accepted delivery is lost only if Kafka loses every copy of it (one
by default, see [deploy/README.md](../deploy/README.md)); a Kafka failure returns 503 and GitHub
shows the delivery as failed, ready to redeliver.

**Replay protection** ([ADR-008](adr/008-api-keys.md)). After the signature and the body check, the
`ReplayGuard` (`ingest/github/replay.py`) claims the SHA-256 of the body in the `webhook_deliveries`
table through the `DeliveryLedger` port. The key is the body, not `X-GitHub-Delivery`: the
signature covers only the body, so a captured delivery sent again under a new id is still caught.
The claim is one statement, `INSERT … ON CONFLICT (body_sha256) DO UPDATE SET received_at = :now
WHERE received_at <= :now - window RETURNING`: a row comes back for a new body or one older than
`TANDEMETRY_GITHUB__REPLAY_WINDOW_H` (24), and of concurrent claims of one body exactly one wins.
A claim or release that takes longer than `TANDEMETRY_GITHUB__REPLAY_TIMEOUT_S` (2) counts as a
ledger failure, so a hanging PostgreSQL never pushes the answer past GitHub's 10 s timeout.
A body claimed within the window answers 202 without publishing (GitHub's Redeliver must not
fail; consumers deduplicate events anyway), is marked `"replayed": true` in the audit record and
counts in `tandemetry_webhook_replays_total`. A failed or cancelled publish releases the claim, so
GitHub's retry after a 503 is published. Two cases keep the claim and turn a later Redeliver within
the window into a replay: the process dies between claim and Kafka ack, or the release itself
fails; GitHub shows the delivery as failed and `tandemetry backfill` recovers its events. When
PostgreSQL fails the delivery is published unchecked (fail open),
`tandemetry_webhook_ledger_failures_total` grows and `TandemetryWebhookLedgerFailing` fires; such a delivery never releases a claim,
so it cannot erase the record of an earlier one. `serve` deletes rows older than the window at
start and every `TANDEMETRY_GITHUB__DELIVERY_PURGE_INTERVAL_S` (3600); the `received_at` index
keeps that a range delete. The receiver makes no GitHub API calls,
so it answers well within GitHub's 10 s delivery timeout, and nothing logs bodies or headers.
Bodies over `TANDEMETRY_API__MAX_BODY_BYTES` (25 MiB, GitHub's delivery cap) get 413 before they
are read in full. Kafka's default message limit is 1 MB, so producers allow
`TANDEMETRY_KAFKA__MAX_MESSAGE_BYTES` (32 MiB, room for the JSON-escaped body) and the
`raw.github` and `events.normalized` topics are created with the same `max.message.bytes`: a
`push` event grows with its commits and paths and can pass 1 MB, and a rejected message would stop
`normalize` on the same batch after every restart.

**Normalizer** (`tandemetry normalize`, consumer group `tandemetry-normalizer`) turns each raw
delivery into events and publishes them to `events.normalized`, committing offsets after the
whole batch is published:

| Delivery | Events | GitHub API |
| --- | --- | --- |
| `pull_request` `opened` | `pull_request` + one `commit` per PR commit | `GET /repos/{repo}/pulls/{n}/commits` |
| `pull_request` `synchronize` | one `commit` per PR commit | same |
| `pull_request` `edited` / `reopened` / `closed` | `pull_request` | — |
| `pull_request` `closed`, merged | `pull_request` + `merge` with changed files | `GET /repos/{repo}/pulls/{n}/files` |
| `pull_request_review` `submitted` | `review` | — |
| `check_run` `completed` | `check_run` | — |
| `push` to the default branch | `push` with every commit of the push | — |

On every push all PR commits are fetched again; known commits get the same `event_id` and
collapse downstream, so no state is needed. A deleted (ghost) author or reviewer produces no
`pull_request`/`review` event; a merge is still recorded. File `patch` text is never read.
The PR endpoints return at most 250 commits and 3000 files; larger PRs stay incomplete, also
after a backfill, which reads the same endpoints.

A `push` event keeps the commits a push added to the default branch with the paths the webhook
lists (added, modified, removed; no line counts), timed by `repository.pushed_at`, the moment the
push landed; the git dates of the commits can be days older. Pushes to other branches or tags,
branch deletions and empty pushes give no event. The webhook carries at most 2048 commits; larger
pushes are truncated, and GitHub leaves the path lists empty for commits too large to list in time,
so those commits change no paths here. `push` has no author: direct pushes are counted as revert and
rework sources, never attributed to an agent or a person. A pull request merge also arrives as a push; telling the two apart is left
to the views, which know every merge commit. Consumers must understand `push` before `normalize`
emits it: an older `consume` or `attribute` treats it as invalid and dead-letters it. Backfill does not
read pushes: recovering them would cost about two API calls per commit on the default branch, so
direct pushes from before the installation are missing.

Failures: a rate limit is waited out until the reset time (capped by
`TANDEMETRY_GITHUB__RATE_LIMIT_MAX_WAIT_S`), or for a minute when a `403` names the secondary rate
limit without saying when to retry. A server error or timeout is retried with exponential backoff
(`RETRY_INITIAL_S` doubling up to `RETRY_MAX_S`). A read follows redirects on the API's own origin,
because GitHub answers the old name of a renamed repository with one; any other redirect is an
error. When GitHub cannot compute a pull request's files (`422`), the merge is recorded with none: the
pull request counts as merged, but is neither found reworked nor reworks others, even if an earlier
delivery had stored its files. A delivery that is malformed, whose repository or pull request is gone
(404/410) or whose commits GitHub cannot list (`422`) is logged (delivery id and position, never the
body) and kept in `raw.github.dlq`, from where `tandemetry replay-dead-letters raw` returns it
([ADR-019](adr/019-dead-letter-topics.md)). Any other API error (e.g. 401 for a revoked key) stops the
worker without committing, like the ClickHouse writer, so nothing is lost while the cause is fixed. `normalize` and `backfill` parse the
App private key before they open Kafka or the API and refuse to start without a usable unencrypted
PEM RSA key. Then, still before Kafka, they ask GitHub which App the key belongs to (`GET /app`), log its
name, and refuse to start if GitHub does not confirm it: it answers 404 for an unknown Client ID, which on a
record would look like a deleted pull request. While GitHub is unavailable or rate limited they wait, for as
long as a batch may, and hold no partition. `TANDEMETRY_GITHUB__VERIFY_APP=false` turns this off for a local stack with a made-up
App. A Client ID and key that both come from another App pass, so check the logged name. Waits within one batch
are bounded by `TANDEMETRY_GITHUB__BATCH_DEADLINE_S` (100 minutes): a batch that would wait longer
stops the worker without committing, and a restart (by the orchestrator) retries it, which is
harmless because ids are stable. The deadline stays below the consumer's `max.poll.interval.ms`
(2 hours, `TANDEMETRY_KAFKA__NORMALIZER_MAX_POLL_INTERVAL_MS`), so the group never evicts a
waiting worker; a single rate-limit wait (at most an hour) always fits. Normalizers scale out up to the partition
count of `raw.github`; each repository stays on one partition and keeps its order.

**GitHub API client.** The App signs a JWT (RS256, `iss` = Client ID, valid 9 minutes, backdated
60 s against clock skew) with its private key, exchanges it for an installation access token
(`POST /app/installations/{id}/access_tokens`, about 1 h; this only mints a token and writes
nothing to repositories) and caches the token per installation until 5 minutes before expiry.
Requests send `X-GitHub-Api-Version: 2022-11-28`, page with `per_page=100` and follow the `Link`
header. The only outbound host is `TANDEMETRY_GITHUB__API_URL` (default `https://api.github.com`;
GitHub Enterprise Server uses `https://<host>/api/v3`). Each page fetches the cached token, so a
long listing survives a token refresh. At startup the client reads `GET /app`. For the backfill it reads only `GET` endpoints:
`/repos/{repo}`, `/pulls?state=all&sort=updated&direction=desc` (paging stops at the first PR
updated before `--since`), `/pulls/{n}/reviews`, `/pulls/{n}/commits`, `/pulls/{n}/files` and
`/commits/{sha}/check-runs?filter=all` (every run, not only the latest per name).

**Backfill** (`tandemetry backfill --installation <id> --repo <owner/name> [--since <ISO date>]`)
publishes the history of one repository straight to `events.normalized`, for pull requests opened
before the App was installed. It lists pull requests updated at or after `--since` (a date or
time; without a zone it is UTC) and publishes them least recently updated first:

| Pull request | Events | GitHub API |
| --- | --- | --- |
| every one | `pull_request` `opened` + one `commit` per PR commit | `/pulls/{n}/commits` |
| closed | `pull_request` `closed` | — |
| merged | `merge` with changed files | `/pulls/{n}/files` |
| submitted reviews | `review` (pending ones skipped) | `/pulls/{n}/reviews` |
| completed check runs of every commit | `check_run` | `/commits/{sha}/check-runs` per commit |

The mappers are the ones the normalizer uses, so each fact gets the `event_id` its webhook would
have, and webhook/backfill overlap collapses in the sinks. The payload may differ: a backfilled
`opened` carries the pull request's current body, labels and head branch, not those at opening,
and `events` (`ReplacingMergeTree`, no version column) keeps the row inserted last. So backfill
history before the installation (`--since` up to the install date) rather than again over periods
webhooks already covered. `edited`/`reopened` are not reconstructed. After each pull request is fully published the command prints
`backfilled #N (k events); resume with --since <updated_at>` (or `skipped #N; …` for one that
could not be read): an interrupted run restarts from
the last printed time and repeats at most that one pull request, which is harmless. Rate limits
and server errors are retried as in the normalizer, bounded per pull request by
`TANDEMETRY_GITHUB__BATCH_DEADLINE_S`; a pull request that is gone (404/410) or malformed is
logged and skipped; any other API error stops the run. Check runs cost one request per commit.

## Deployment

- Local / trial: `docker compose up` (single node). `deploy/docker-compose.yml` runs the
  infrastructure (Kafka, ClickHouse, PostgreSQL, Grafana, Prometheus, Tempo); with profile `app` it also runs `migrate`,
  `serve`, `normalize`, `consume` and `attribute` from the repository's `Dockerfile`, see
  [deploy/README.md](../deploy/README.md).
- Kubernetes: the Helm chart `deploy/helm/tandemetry` installs `serve`, `normalize`, `consume`
  and `attribute` as Deployments and runs `kafka-topics` then `migrate` as pre-install/pre-upgrade
  hook Jobs, on Kafka, ClickHouse and PostgreSQL that already exist; passwords and GitHub App
  credentials come from existing Secrets, each workload only the ones it uses; `serve` is probed
  on `/healthz`, the workers on the ops `/metrics` port; the image stops on SIGINT
  ([ADR-013](adr/013-kubernetes-deployment.md)). `deploy/k3d/` runs the data stores for a local
  cluster, see [deploy/README.md](../deploy/README.md#run-on-kubernetes-k3d). With
  `keda.enabled`, KEDA scales `normalize`, `consume` and `attribute` on their consumer-group lag
  read from the broker, between 1 replica and the topic's partition count.
  Every pod meets the Pod Security Standard `restricted`: non-root, no capabilities, read-only
  root filesystem, and each command connects to ClickHouse and PostgreSQL as its own user with
  only the grants it uses ([ADR-014](adr/014-hardened-runtime.md)). By default the chart also
  encrypts every store connection and verifies the server's certificate and host name: Kafka over
  `SASL_SSL` with a SCRAM user per command (KEDA reads lag as the worker's user), ClickHouse over
  HTTPS, PostgreSQL with `verify-full`, against a CA from a Secret or the image's system CAs. The
  settings (`TANDEMETRY_KAFKA__SECURITY_PROTOCOL`, `TANDEMETRY_CLICKHOUSE__SECURE`,
  `TANDEMETRY_POSTGRES__SSL_MODE`, each with a `CA_FILE`) default to the plaintext local stack.
  Only `/webhooks/github` and `/api/v1` of `serve` are exposed, through a Gateway API `HTTPRoute`
  or an `Ingress` with TLS at the edge. NetworkPolicies, on by default, deny every pod of the
  release all traffic except DNS and its own flows to the stores, GitHub (`normalize` only), the
  collector and from the edge and scrapers; the peers are values, and the render fails while a
  required one is missing.

## Security

The threat model, data inventory and SOC 2 mapping are in [security.md](security.md).

GitHub App with read-only permissions (`deploy/github-app/manifest.json`, setup in
[github-app.md](github-app.md)); webhook secret, App private key and PostgreSQL password via env/K8s
secrets; no data leaves the customer's infrastructure, except weekly totals to Slack if the report is
turned on ([ADR-017](adr/017-weekly-slack-report.md)). Grafana reads ClickHouse through its own
read-only user (`deploy/clickhouse/users.d/grafana.xml`), never the writer's credentials, and
its usage reporting, update checks and plugin downloads are off.

Every HTTP response the routes answer (not the bare 500 of an unhandled error) carries
`X-Content-Type-Options: nosniff`, `Referrer-Policy: no-referrer`, `Cache-Control: no-store` and
`Content-Security-Policy: default-src 'none'; frame-ancestors 'none'` (the service serves no HTML),
unless a route sets one of them itself. Every process logs JSON lines to stderr (HTTP clients only
from WARNING, so no request URL); `serve` writes one audit record per answered request except health
probes on the `tandemetry.audit` logger (replacing uvicorn's access log): method, route template,
status, duration, client address, principal (the key id after a valid API key, also on a 403,
`github-webhook` after a valid signature, `null` otherwise) and `replayed` (a signed webhook body
seen within the replay window). The record never holds a credential,
the raw path or the query string. Behind a proxy the client address is the proxy's unless
`TANDEMETRY_API__TRUSTED_PROXIES` names it (never `*`). `tandemetry_http_auth_failures_total{route}`
counts 401 and 403 answers. The Metrics API is rate limited per client address before the key is
checked and per key id after it, with GCRA in memory, `RateLimit` headers and `429` with `Retry-After`;
webhooks are not limited ([ADR-011](adr/011-api-rate-limiting.md)). Several `serve` replicas share the
limits in Redis; without it each limits on its own ([ADR-018](adr/018-shared-rate-limit-state.md)).
