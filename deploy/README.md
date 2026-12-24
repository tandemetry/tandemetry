# Local stack

Single-node Kafka (KRaft), ClickHouse and PostgreSQL 17 for local development.
Requires Docker with Compose v2.30 or newer.

A plain `up` starts the infrastructure only. The application runs either on the host
(`uv run …`, the sections below) or in containers with compose profile `app`, see
[Run the pipeline in containers](#run-the-pipeline-in-containers). Use one of the two at a time.

## Start

```bash
cp deploy/.env.example deploy/.env
docker compose -f deploy/docker-compose.yml --env-file deploy/.env up -d --wait
```

`docker compose ps -a` should show `kafka`, `clickhouse`, `postgres`, `grafana` and `prometheus` as healthy.
Start hooks create the Kafka topics in `kafka` and the database roles in `postgres`; `up --wait`
returns only after both hooks succeed. The first `up` builds the Grafana image (`deploy/grafana/`).

## Services

| Service | Host address | Container address |
| --- | --- | --- |
| Kafka | `localhost:29092` | `kafka:9092` |
| ClickHouse HTTP / native | `localhost:8123` / `localhost:9000` | `clickhouse:8123` / `clickhouse:9000` |
| PostgreSQL | `localhost:5432` (`POSTGRES_HOST_PORT`) | `postgres:5432` |
| Grafana | `http://localhost:3000` (`GRAFANA_HOST_PORT`) | `grafana:3000` |
| Prometheus | `http://localhost:9090` (`PROMETHEUS_HOST_PORT`) | `prometheus:9090` |
| Tempo API / OTLP HTTP | `http://localhost:3200` (`TEMPO_HOST_PORT`) / `http://localhost:4318` (`TEMPO_OTLP_HOST_PORT`) | `tempo:3200` / `tempo:4318` |

All ports are bound to `127.0.0.1`. Credentials come from `deploy/.env`.

Kafka has two listeners. Containers use `kafka:9092`; clients on your machine must use
`localhost:29092`, because the broker advertises that address to host clients.
Topics `raw.github` and `events.normalized` are created with
`KAFKA_TOPIC_PARTITIONS` partitions (default 3, replication factor 1), and their
[dead-letter topics](#dead-letters) with one. `KAFKA_MAX_MESSAGE_BYTES`
(default 32 MiB) sets both the topics' message limit and the applications' producer and fetch limit, so the two cannot drift apart.
The broker never creates a topic on its own (`KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`): every
command checks at start that its topic exists and otherwise stops with one line, so a mistyped
`TANDEMETRY_KAFKA__*_TOPIC` cannot quietly run on a new one-partition topic.

## Verify

```bash
alias dc='docker compose -f deploy/docker-compose.yml --env-file deploy/.env'

dc exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
echo hello | dc exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:9092 --topic smoke.test
dc exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
  --topic smoke.test --from-beginning --max-messages 1

curl localhost:8123/ping
dc exec clickhouse sh -c \
  'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -q "SHOW DATABASES"'

dc exec postgres pg_isready -U tandemetry -d tandemetry
dc exec postgres psql -U tandemetry -d tandemetry -c 'select version()'
```

The ClickHouse and PostgreSQL examples read credentials from the containers' environment; pass
your own `POSTGRES_USER` / `POSTGRES_DB` values from `deploy/.env` if you changed them.

## Run the application against the stack

The application reads `TANDEMETRY_*` variables; nested settings use `__`
(`TANDEMETRY_CLICKHOUSE__HOST`, default `localhost:8123`). The containers and the Helm chart give
each command its own database user with only the grants it needs
([ADR-014](../docs/adr/014-hardened-runtime.md)); on your machine one shell runs every command, so
use the `tandemetry_migrate` users, which own the schema (`migrate` and `api-keys` also need
PostgreSQL's):

```bash
set -a; source deploy/.env; set +a
export TANDEMETRY_CLICKHOUSE__USERNAME=tandemetry_migrate \
       TANDEMETRY_CLICKHOUSE__PASSWORD="$CLICKHOUSE_MIGRATE_PASSWORD" \
       TANDEMETRY_CLICKHOUSE__DATABASE="$CLICKHOUSE_DB" \
       TANDEMETRY_POSTGRES__PORT="${POSTGRES_HOST_PORT:-5432}" \
       TANDEMETRY_POSTGRES__USERNAME=tandemetry_migrate \
       TANDEMETRY_POSTGRES__PASSWORD="$POSTGRES_MIGRATE_PASSWORD" \
       TANDEMETRY_POSTGRES__DATABASE="$POSTGRES_DB"

uv run tandemetry migrate     # applied: 0001_events.sql …; PostgreSQL at revision 0003 (safe to repeat)
dc exec clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" \
  --password "$CLICKHOUSE_PASSWORD" -d "$CLICKHOUSE_DB" -q "SHOW CREATE TABLE events"'
```

`events` is a `ReplacingMergeTree`: a redelivered event is removed on a background merge, so
queries that must not double-count use `FINAL` (`SELECT count() FROM events FINAL`).

## Publish a sample event

`tandemetry publish-sample` sends one fixed event to `events.normalized` (Kafka on
`localhost:29092`, override with `TANDEMETRY_KAFKA__BOOTSTRAP_SERVERS`). The key is the
repository id, so all events of a repository land in one partition and keep their order.

```bash
uv run tandemetry publish-sample      # published f9976cac-… to events.normalized
dc exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
  --topic events.normalized --from-beginning --max-messages 1 \
  --formatter-property print.key=true --formatter-property print.partition=true
dc exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 \
  --topic events.normalized         # events.normalized:<partition>:<message count>
```

Running the command twice stores two messages with the same `event_id`; the ClickHouse sink
keeps one row (see `events` above).

## Dead letters

A record that fails on its own does not stop a worker. It is not a valid webhook or event, or GitHub
answers 404, 410 or 422 for it. `normalize` keeps such a record in `raw.github.dlq`, `consume` and
`attribute` in `events.normalized.dlq`, and the worker moves on ([ADR-019](../docs/adr/019-dead-letter-topics.md)).
Any other failure, such as a revoked key or ClickHouse being down, stops the worker and loses nothing.

The `TandemetryRecordsRejected` alert tells you when it happens. List the dead letters and why they failed.
The list includes those already replayed, because Kafka keeps them until their retention ends:

```bash
dc exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic raw.github.dlq --from-beginning --timeout-ms 5000 \
  --formatter-property print.headers=true --formatter-property print.value=false
```

The headers `tandemetry-dlq-reason`, `-error`, `-group`, `-topic`, `-partition`, `-offset` and `-failed-at`
describe the failure. After you fix its cause, copy the records back:

```bash
dc --profile app run --rm -T migrate replay-dead-letters raw
```

Use `events` for `events.normalized.dlq`. It prints how many records it copied; the next run takes only dead
letters added since. A record that fails again returns to the dead-letter topic, so a pull request deleted on
GitHub comes back after every replay, which is harmless. After the first replay this shows how many still
wait, in the column `LAG`:

```bash
dc exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group tandemetry-replay
```

Dead letters are deleted after `KAFKA_DEAD_LETTER_RETENTION_DAYS` (default 30, at least 1), up to about a week later on
a quiet topic. `raw.github.dlq` holds whole webhook bodies.

## Consume into ClickHouse

`tandemetry consume` moves events from `events.normalized` into the `events` table until Ctrl+C.
With the ClickHouse variables from "Run the application against the stack" exported:

```bash
uv run tandemetry migrate
uv run tandemetry consume             # terminal 1: consuming events.normalized as tandemetry-clickhouse

uv run tandemetry publish-sample      # terminal 2, twice
uv run tandemetry publish-sample
dc exec clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" \
  --password "$CLICKHOUSE_PASSWORD" -d "$CLICKHOUSE_DB" -q "SELECT count() FROM events FINAL"'   # 1
dc exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
  --describe --group tandemetry-clickhouse          # LAG 0 on every partition
```

Replay everything (redelivery): stop `consume` with Ctrl+C, reset the group, start it again;
the count stays the same.

```bash
dc exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
  --group tandemetry-clickhouse --topic events.normalized --reset-offsets --to-earliest --execute
```

A reset is rejected while a consumer is running; after a hard kill wait about 10 s (the
consumer's session timeout) for the group to become empty.

## Attribute pull requests

`tandemetry attribute` labels every pull request in `events.normalized` as `agent`, `human` or
`mixed` and stores the result in `pull_request_attributions` until Ctrl+C. It is a separate
consumer group, so it runs next to `consume`:

```bash
uv run tandemetry attribute           # terminal 3: attributing events.normalized as tandemetry-attribution
dc exec clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" \
  --password "$CLICKHOUSE_PASSWORD" -d "$CLICKHOUSE_DB" \
  -q "SELECT repo, pull_request, label, agent, rule_kind, confidence FROM pull_request_attributions FINAL"'
```

Re-attribute after a change to the rules or the catalog: stop `attribute`, reset only its group,
start it again. Kafka keeps 7 days of events by default; for older pull requests run the backfill
again, which is idempotent.

```bash
dc exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
  --group tandemetry-attribution --topic events.normalized --reset-offsets --to-earliest --execute
```

## Query metrics

`tandemetry migrate` also creates the metric views. With attributed pull requests in ClickHouse:

```bash
dc exec clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" \
  --password "$CLICKHOUSE_PASSWORD" -d "$CLICKHOUSE_DB" \
  -q "SELECT week, cohort, pull_requests, pr_share, merge_rate FROM weekly_metrics WHERE scope = '\''all'\'' AND breakdown = '\''cohort'\'' ORDER BY week, cohort FORMAT PrettyCompact"'
```

`weekly_metrics` holds every week four ways: `scope` is `all` (every repository) or `repository`
(one row set per `repo_id`, named by `repo`), `breakdown` is `cohort` or `agent` (with `mixed` and
`autonomy`). Filter on both; `pull_request_facts` shows the per pull request input. Reverts and
rework are in `weekly_outcomes`, with the same two columns, per pull request in `pull_request_outcomes`:

```bash
dc exec clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" \
  --password "$CLICKHOUSE_PASSWORD" -d "$CLICKHOUSE_DB" \
  -q "SELECT week, repo, agent, merged, settled, rework_rate FROM weekly_outcomes WHERE scope = '\''repository'\'' AND breakdown = '\''agent'\'' ORDER BY week, repo, agent FORMAT PrettyCompact"'
```

`migrate` drops the views these two replaced (`weekly_cohort_metrics`, `weekly_agent_metrics`,
`weekly_cohort_outcomes`, `weekly_agent_outcomes`); restart `serve` after it.

Rework compares changed lines ([ADR-009](../docs/adr/009-line-level-rework.md)). Merges stored
before that carry no line ranges and count file-level until `backfill` is run again for their
period (same event ids, the newer rows win). When upgrading a running deployment, restart
`consume` and `attribute` before `normalize` and `backfill`: older consumers reject events with
the new fields.

Rework ignores lock files, Markdown and `docs/`. To ignore more paths, list them in a YAML file, point
`TANDEMETRY_REWORK__CUSTOM_IGNORED_PATHS` at it and run `migrate` again (add
`TANDEMETRY_REWORK__REPLACE_BUILT_IN_IGNORES=true` to use only your list); the newest list is in
`rework_ignored_paths`:

```bash
printf 'paths:\n  - "gen/**"\n  - "*.pb.go"\n' > /tmp/rework-ignored.yaml
TANDEMETRY_REWORK__CUSTOM_IGNORED_PATHS=/tmp/rework-ignored.yaml uv run tandemetry migrate
dc exec clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" \
  --password "$CLICKHOUSE_PASSWORD" -d "$CLICKHOUSE_DB" \
  -q "SELECT patterns, synced_at FROM rework_ignored_paths ORDER BY synced_at DESC LIMIT 1"'
```

## Event retention

ClickHouse keeps every event until you set a limit, in days
([ADR-016](../docs/adr/016-event-retention.md)). `migrate` applies it:

```bash
TANDEMETRY_RETENTION__EVENTS_DAYS=365 uv run tandemetry migrate
```

It prints `events kept 365 days`. In compose set `EVENT_RETENTION_DAYS` in `deploy/.env`, in the
Helm chart `clickhouse.eventRetentionDays`; both apply it whenever `migrate` runs, so a later
`migrate` without the setting keeps everything again. `helm rollback` does not run `migrate`: to undo a
limit, set the value and run `helm upgrade`.

**Deletion cannot be undone and shortens the metrics.** Metrics are computed from the events, so a
pull request leaves every report once its opening is older than the limit, and the oldest weeks
shrink day by day. Commits are often older than their pull request and expire first, so in its last
days a pull request can also lose its failed checks, a revert or an agent label. Keep events well
longer than the longest period you report on: 90 to 3650 days, or `0` for forever. Setting a limit deletes the older events at once, in the background; after
that ClickHouse removes expired events when it merges data, usually within a day.

The limit covers `events`, the only ClickHouse table with names, emails and commit messages.
`pull_request_attributions` keeps the repository, number, label, agent, matched rule and time of
each pull request. Kafka topics (`raw.github` holds whole webhook bodies) and your backups have
their own retention, which you set there.

An existing installation needs one more grant before it sets a limit, or before it upgrades if you
set a TTL on `events` by hand (`migrate` replaces it with the setting). As an admin:
`GRANT ALTER TTL ON tandemetry.events TO tandemetry_migrate`.

## PostgreSQL migrations

`tandemetry migrate` applies them; the `alembic` CLI is for writing new ones
([ADR-012](../docs/adr/012-postgres-migrations.md)). With the PostgreSQL variables from
"Run the application against the stack" exported and the stack up:

```bash
uv run alembic current
uv run alembic revision --autogenerate -m "Add a column"
uv run alembic upgrade head
uv run alembic downgrade -1
uv run alembic history
```

`current` prints `0003 (head)` on a migrated database. `revision --autogenerate` compares
`src/tandemetry/storage/postgres_schema.py` with the database and writes the next numbered file to
`src/tandemetry/storage/postgres_migrations/versions/`, already formatted; with no changes it
writes nothing. Change the schema module first, then generate, then read the file: renames,
data moves and server defaults need editing by hand. Each revision must keep the previous release
working (add first, drop in a later release), and `downgrade` is for your own database only.
Every migration holds a PostgreSQL advisory lock, so a second `migrate` waits and applies
nothing twice, and gives up on a table lock after `TANDEMETRY_POSTGRES__MIGRATION_LOCK_TIMEOUT_S`
(5 s) instead of stalling the queries behind it: rerun `migrate` once the long transaction ends.

## API keys

Each consumer of the Metrics API gets its own key ([ADR-008](../docs/adr/008-api-keys.md)). With
the PostgreSQL variables from above exported and `migrate` run:

```bash
uv run tandemetry api-keys create --name local-script --expires-in-days 30 --actor "$USER" --reason "local test"
uv run tandemetry api-keys list
uv run tandemetry api-keys revoke <id> --actor "$USER"
uv run tandemetry api-keys history
```

`create` prints `tdm_<id>_<secret>` once on stdout (its expiry goes to stderr, so
`KEY=$(… create …)` captures the key alone) and never again: only the SHA-256 of the secret is
stored. Names hold 1–200 characters, lifetimes 1–3650 days. `list` shows id, name, scopes, created, expires, status (`active`, `expired`, `revoked`)
and last use; `revoke` is safe to repeat.

`--actor` says who makes the change and is required; `--reason` is optional, for example a ticket. Both are
recorded as given, not verified ([ADR-020](../docs/adr/020-api-key-audit.md)). `history` shows every key
created and every attempt to revoke a well-formed id, known or not; the database refuses to change or delete these records.

Inside the stack use
`dc --profile app run --rm migrate api-keys list`; `serve` in the stack reads the same
database.

## Read metrics over HTTP

`serve` answers `GET /api/v1/metrics/cohorts` and `/agents` to a key with the `metrics:read` scope
(see "API keys" above). Keep one for local use in `~/.tandemetry.env`, then start `serve`:

```bash
source ~/.tandemetry.env && uv run tandemetry migrate
printf 'export TDM_KEY=%s\n' "$(uv run tandemetry api-keys create --name local-curl --expires-in-days 30 --actor "$USER")" >> ~/.tandemetry.env
source ~/.tandemetry.env && uv run tandemetry serve
```

In a second terminal:

```bash
source ~/.tandemetry.env
curl -s -H "Authorization: Bearer $TDM_KEY" 'http://127.0.0.1:8000/api/v1/metrics/cohorts?from=2026-11-01' | python3 -m json.tool
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8000/api/v1/metrics/cohorts
curl -s -H "Authorization: Bearer $TDM_KEY" 'http://127.0.0.1:8000/api/v1/metrics/agents?from=2026-11-01' | python3 -m json.tool
curl -s -H "Authorization: Bearer $TDM_KEY" 'http://127.0.0.1:8000/api/v1/metrics/agents?from=2026-11-01&repo=tandemetry/tandemetry' | python3 -m json.tool
curl -s -H "Authorization: Bearer $TDM_KEY" http://127.0.0.1:8000/api/v1/openapi.json | python3 -m json.tool | head
uv run tandemetry api-keys list
```

The first prints `from`, `to` (snapped to Mondays), `repo` (null) and one row per week and cohort,
the same numbers as the `all` cohort rows of `weekly_metrics` and `weekly_outcomes`; the second
prints 401; the third prints one row per week and agent (`autonomy`, `mixed` and the outcomes per
agent); the fourth the same for one repository only; `list` shows the key's last use (written at
most once a minute). An unknown, expired, revoked or malformed key gets 401, a key without
`metrics:read` 403, and 503 means PostgreSQL or ClickHouse did not answer (the `serve` log says
which). Revoking a key takes effect on the next request, without a restart.

**Moving from `TANDEMETRY_API__METRICS_TOKEN`.** The shared token is gone; `serve` ignores the
variable. Create one key per consumer with `api-keys create`, hand it over, and delete the
`TANDEMETRY_API__METRICS_TOKEN` line from `~/.tandemetry.env` and `deploy/serve.env`.

## Weekly Slack report

`tandemetry report slack` posts one message with last week's numbers, agents against humans, to a
Slack [incoming webhook](https://docs.slack.dev/messaging/sending-messages-using-incoming-webhooks/)
([ADR-017](../docs/adr/017-weekly-slack-report.md)). It reads the Metrics API, so `serve` must be
running, and sends only totals per cohort and agent.

| Variable | Default | Meaning |
| --- | --- | --- |
| `TANDEMETRY_REPORT__API_URL` | `http://127.0.0.1:8000` | where `serve` answers |
| `TANDEMETRY_REPORT__API_KEY` | empty | a key with `metrics:read` |
| `TANDEMETRY_REPORT__API_TIMEOUT_S` | 75 | longest wait for the Metrics API |
| `TANDEMETRY_REPORT__SLACK__WEBHOOK_URL` | unset | the webhook; `https`, or `http` on this machine only |
| `TANDEMETRY_REPORT__SLACK__TIMEOUT_S` | 10 | longest wait for Slack |

See the message first; a dry run posts nothing and needs no webhook:

```bash
source ~/.tandemetry.env
TANDEMETRY_REPORT__API_KEY="$TDM_KEY" uv run tandemetry report slack --dry-run
```

It prints the JSON that Slack would get. Paste its `blocks` into Slack's
[Block Kit Builder](https://app.slack.com/block-kit-builder) to see it rendered.

The numbers cover the last complete week, Monday to Sunday in UTC. Reverts and rework are counted for 14
days after a merge, so they come from the week two weeks earlier and are labelled with their own dates.
`-` means there is nothing to measure.

With the application in containers, put the secrets in `deploy/report.env` (git-ignored, read by this
one service). Give the key a long lifetime and a reminder: the report stops when it expires.

```bash
cp deploy/report.env.example deploy/report.env
chmod 600 deploy/report.env
dc --profile app run --rm -T migrate api-keys create --name slack-report --expires-in-days 365 --actor "$USER"
```

Fill in the file, then try it and post for real:

```bash
dc run --rm slack-report report slack --dry-run
dc run --rm slack-report
```

Compose has no scheduler. A line for cron on the host, Mondays at 08:00 in the host's time zone:

```
0 8 * * 1 cd /path/to/tandemetry && docker compose -f deploy/docker-compose.yml --env-file deploy/.env run --rm slack-report
```

On Kubernetes the chart does it, see [Weekly report on Kubernetes](#weekly-report-on-kubernetes).

The exit code says whether running it again is safe:

| Exit code | Meaning |
| --- | --- |
| 0 | posted |
| 1 | nothing was posted: a missing setting, the Metrics API failed, or Slack refused the message |
| 3 | unknown: Slack failed, answered without its `ok`, or the connection broke midway; look at the channel first |

## Dashboards (Grafana)

Open `http://localhost:3000` and sign in as `admin` with `GRAFANA_ADMIN_PASSWORD` from
`deploy/.env`. **Dashboards → Tandemetry** holds three dashboards. Two compare agents and humans
per week over the last 90 days by default:

- **Agents vs humans** (`/d/agents-vs-humans`): one line per cohort (`agent`, `human`, `mixed`)
  for PR share, merge rate, CI failure rate, revert rate, rework rate and the median hours to
  the first review and to merge.
- **Agent comparison** (`/d/agent-comparison`): the same metrics with one line per agent, plus
  autonomy (the share of an agent's merged pull requests labelled `agent` rather than `mixed`).
  PR share here is the agent's share of all pull requests of the week, so the agents add up to
  1 minus the human share.

The third, **Tandemetry health** (`/d/tandemetry-health`), reads Prometheus instead of ClickHouse
and shows whether the pipeline is healthy now (last 6 hours, refreshed every 30 s):

- **Overview**: workers up (of `serve`, `normalize`, `consume`, `attribute` with at least one
  live target, so extra replicas do not hide a dead worker; red below 4), alerts
  firing, total consumer lag and the share of API answers with a 5xx status over 5 minutes.
- **Pipeline**: records per second by worker and outcome, the rejected share, batch duration and
  batch size (95th percentile) and consumer lag by worker and topic.
- **Kafka and GitHub**: publishes per second by topic and outcome, GitHub API calls by status and
  seconds spent waiting for a GitHub rate limit.
- **API**: requests per second by route and status class, latency (95th percentile) by route,
  refused credentials (401/403) and rate-limited requests (429) per 5 minutes, the windows the
  alert rules use.
- **Processes**: resident memory and CPU per worker (Linux, so in containers).

A panel that says **No data** has nothing to count yet: Kafka publishes appear after the first
webhook, GitHub calls after the first enrichment or backfill. A share is empty, not 0, while its worker is idle.
The 401/403 and 429 panels count per 5 minutes like the alerts; zoomed out past about two days a
point stands for more than 5 minutes and short spikes fall between points. Every metric it shows is listed under
[Service metrics](#service-metrics-prometheus).

![Agents vs humans](../docs/assets/grafana-agents-vs-humans.png)
![Agent comparison](../docs/assets/grafana-agent-comparison.png)

The **Repository** drop-down filters both. **All** reads the views' `scope = 'all'` rows,
one repository reads its own `scope = 'repository'` rows, so no panel ever adds repositories
together. Every panel runs the same filter; open **Inspect → Query** on a panel to see the SQL
Grafana sent. A gap in a line is a week without a value, not 0: no pull request of that cohort
or agent, nothing closed yet (merge rate), or merges younger than 14 days (revert and rework
rates, which settle after 14 days) no review yet (median hours to the first review) or no merge yet (median hours to merge).

How it is put together:

- `deploy/grafana/Dockerfile` pins the Grafana version and installs the ClickHouse plugin at
  build time with a pinned version. Nothing is downloaded when the container starts, and the
  plugin files belong to root, so the Grafana process cannot change them. Grafana checks the
  plugin's signature when it loads it.
- `deploy/grafana/grafana.ini` turns off everything that calls out: usage reporting, update
  checks, the news feed, external snapshots, Gravatar and plugin preinstall. It also sends a
  Content Security Policy and keeps the session cookie `SameSite=Strict`. Sign-up and anonymous
  access stay off, as in Grafana's defaults.
- `deploy/grafana/provisioning/datasources/clickhouse.yaml` creates the data source on every
  start (uid `clickhouse`, not editable in the UI). Grafana fills `$CLICKHOUSE_DB` and
  `$CLICKHOUSE_GRAFANA_PASSWORD` from its environment.
- Grafana signs in to ClickHouse as `grafana`, defined in `deploy/clickhouse/users.d/grafana.xml`.
  ClickHouse reads that file on every start and takes the password from
  `CLICKHOUSE_GRAFANA_PASSWORD`. Two independent locks keep it read-only: the grant is only
  `SELECT ON tandemetry.*`, and the profile sets `readonly = 2`, which rejects every write and
  DDL statement but still lets a query set its own settings (the metric views need that;
  `readonly = 1` would reject them). Constraints cap `max_execution_time` (60 s),
  `max_memory_usage` (2 GB), `max_result_rows` (1 M) and concurrent queries (16) and forbid 0,
  which means unlimited. Table functions such as `url()` and `file()` are denied too.
- `deploy/grafana/provisioning/dashboards/tandemetry.yaml` loads every JSON file in
  `deploy/grafana/dashboards/`. The dashboards cannot be saved from the UI or deleted; edit the
  JSON and Grafana picks the change up within about 10 seconds. Each panel is a raw SQL query in
  time series format: the plugin turns the rows `(week, cohort or agent, value)`, ordered by
  week, into one line per cohort or agent.
- Grafana keeps no volume: everything it shows is provisioned from files, so recreating the
  container loses nothing.

Check it:

```bash
set -a; source deploy/.env; set +a
curl -s -u "admin:$GRAFANA_ADMIN_PASSWORD" http://127.0.0.1:3000/api/datasources/uid/clickhouse/health
curl -s -u "admin:$GRAFANA_ADMIN_PASSWORD" 'http://127.0.0.1:3000/api/search?type=dash-db' | python3 -m json.tool
dc exec clickhouse sh -c 'clickhouse-client --user grafana --password "$CLICKHOUSE_GRAFANA_PASSWORD" -d "$CLICKHOUSE_DB" -q "SELECT count() FROM weekly_metrics"'
dc exec clickhouse sh -c 'clickhouse-client --user grafana --password "$CLICKHOUSE_GRAFANA_PASSWORD" -d "$CLICKHOUSE_DB" -q "DROP VIEW weekly_metrics"'
dc exec clickhouse sh -c 'clickhouse-client --user grafana --password "$CLICKHOUSE_GRAFANA_PASSWORD" -d "$CLICKHOUSE_DB" -q "SELECT 1 SETTINGS max_execution_time = 0"'
```

The first prints `"status":"OK"`, the second lists `agent-comparison` and `agents-vs-humans`,
the third a number, the fourth `ACCESS_DENIED` and the fifth `SETTING_CONSTRAINT_VIOLATION`.

## Receive GitHub webhooks

Needs a GitHub App installed on the repositories and `~/.tandemetry.env`, see
[docs/github-app.md](../docs/github-app.md). A session uses four terminals, each started from the
repository root:

| Terminal | Command | Ready when it prints |
| --- | --- | --- |
| 0 | `cloudflared tunnel --url http://localhost:8000` | `https://<random>.trycloudflare.com` |
| 1 | `source ~/.tandemetry.env && uv run tandemetry migrate && uv run tandemetry serve` | `Uvicorn running on http://127.0.0.1:8000` |
| 2 | `source ~/.tandemetry.env && uv run tandemetry normalize` | `normalizing raw.github as tandemetry-normalizer` |
| 3 | `source ~/.tandemetry.env && uv run tandemetry consume` | `consuming events.normalized as tandemetry-clickhouse` |

1. Start the stack (`dc up -d --wait`, see [Start](#start)).
2. Start terminal 0 and copy the tunnel URL. The URL is new on every start: set the App's
   **Webhook URL** (App settings → **General**) to `https://<random>.trycloudflare.com/webhooks/github`
   and **Save changes**. Run one tunnel only.
3. Start terminals 1–3. `normalize` and `consume` then wait silently for messages.
4. App settings → **Advanced → Recent Deliveries** → `ping` → **Redeliver**: GitHub shows 204 and
   terminal 1 logs `POST /webhooks/github … 204`.
5. Work on an installed repository as usual (open a pull request, push, review, let CI run,
   merge); deliveries of subscribed events get 202 (`ping` and `installation.*` get 204). Check the result with the queries below.

Stop with Ctrl+C in each terminal, then `dc stop` or leave the stack running.

Without GitHub, send a signed delivery yourself (`serve` only needs the webhook secret):

```bash
body='{"action":"opened","repository":{"id":1296269,"full_name":"octocat/Hello-World"}}'
sig=$(printf '%s' "$body" | openssl dgst -sha256 -hmac "$TANDEMETRY_GITHUB__WEBHOOK_SECRET" | sed 's/^.* //')
curl -i localhost:8000/webhooks/github -H 'X-GitHub-Event: pull_request' \
  -H 'X-GitHub-Delivery: local-1' -H "X-Hub-Signature-256: sha256=$sig" --data-raw "$body"
                                     # HTTP/1.1 202 Accepted
curl -i localhost:8000/webhooks/github -H 'X-GitHub-Event: pull_request' \
  -H 'X-GitHub-Delivery: local-2' -H "X-Hub-Signature-256: sha256=$sig" --data-raw "$body"
                                     # HTTP/1.1 202 Accepted, a replay: nothing published
curl -i localhost:8000/webhooks/github -H 'X-GitHub-Event: pull_request' \
  -H 'X-Hub-Signature-256: sha256=00' --data-raw "$body"   # HTTP/1.1 401 Unauthorized
dc exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
  --topic raw.github --from-beginning --max-messages 1 --formatter-property print.key=true
```

The second `curl` sends the same signed body again under another delivery id: `serve` answers 202
but publishes nothing, the audit record says `"replayed": true` and
`tandemetry_webhook_replays_total` grows. A replay is recognised by the SHA-256 of the body, which
the signature covers, so changing the unsigned `X-GitHub-Delivery` header does not get it through
([ADR-008](../docs/adr/008-api-keys.md)). Within `TANDEMETRY_GITHUB__REPLAY_WINDOW_H` (24) hours
the same body is a replay; `serve` forgets older bodies every
`TANDEMETRY_GITHUB__DELIVERY_PURGE_INTERVAL_S` (3600) seconds. To send the sample again, change
the body (for example the `id`).

This body is too short for the normalizer: it logs `rejected delivery local-1 … pull_request…`,
keeps the record in `raw.github.dlq` and moves on. With the App installed, check what arrived from GitHub:

```bash
dc exec clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" \
  --password "$CLICKHOUSE_PASSWORD" -d "$CLICKHOUSE_DB" \
  -q "SELECT type, count() FROM events FINAL GROUP BY type ORDER BY type"'
dc exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
  --describe --group tandemetry-normalizer          # LAG 0 once everything is normalized
dc exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
  --describe --group tandemetry-clickhouse          # LAG 0 once everything is stored
```

Each completed CI job is one `check_run`, a submitted review one `review`, a merged pull request
one `pull_request` and one `merge`; the full mapping is in
[docs/github-app.md](../docs/github-app.md#5-check-deliveries).

Redeliver any delivery from the App's **Advanced** page: within 24 hours `serve` answers 202 and
publishes nothing, so the counts stay the same. A delivery that failed (503 while Kafka was down)
has its record removed again, so its redelivery is published; only if `serve` died mid-delivery
does the record stay, and `tandemetry backfill` recovers those events. An older redelivery is published again, and
the table briefly holds a second physical row with the same `event_id`
(`SELECT count() FROM events` grows), which `FINAL` and the next background merge remove. When
PostgreSQL is down or does not answer within `TANDEMETRY_GITHUB__REPLAY_TIMEOUT_S` (2) seconds,
`serve` publishes every signed delivery unchecked (fail open), counts
`tandemetry_webhook_ledger_failures_total` and fires `TandemetryWebhookLedgerFailing`: losing an
event is worse than a replay.

## Backfill history

Pull requests from before the installation come from `tandemetry backfill`, which needs only the
stack and `consume` (no tunnel, `serve` or `normalize`):

```bash
uv run tandemetry backfill --installation <id> --repo <owner/name>   # needs ~/.tandemetry.env
```

Then run the ClickHouse query above: `commit` and `merge` now cover the history, and running the
backfill again leaves the counts unchanged. Details and resuming:
[docs/github-app.md](../docs/github-app.md#6-backfill-history).

## Service metrics (Prometheus)

`serve`, `normalize`, `consume` and `attribute` serve Prometheus metrics on their own port once
`TANDEMETRY_OBSERVABILITY__METRICS_PORT` is set ([ADR-010](../docs/adr/010-observability.md)).
The port binds `127.0.0.1` (`TANDEMETRY_OBSERVABILITY__METRICS_HOST`) and is never the webhook
port. Each process needs its own port:

```bash
source ~/.tandemetry.env && TANDEMETRY_OBSERVABILITY__METRICS_PORT=9464 uv run tandemetry consume
```

The command prints `metrics on http://127.0.0.1:9464/metrics`. In a second terminal:

```bash
curl -s http://127.0.0.1:9464/metrics | grep '^tandemetry_'
```

`tandemetry_consumer_records_total{outcome="rejected"}` grows by one per record that is not a
valid event (for `normalize`: an invalid delivery, or one whose pull request no longer exists) and
`outcome="accepted"` by one per other record: a stored event for `consume`, an attributed event
for `attribute`, a normalized delivery for `normalize`, even when it yields no event (an edited
review). `tandemetry_consumer_batch_records` and
`tandemetry_consumer_batch_duration_seconds` are histograms per batch, from receiving it to
committing it; polls that return nothing are not counted. On Linux the `process_*` metrics
(CPU, memory, open files) are there too. Counters start at 0 on every start.

| Metric | Command | Labels |
| --- | --- | --- |
| `tandemetry_consumer_lag_records` | `normalize`, `consume`, `attribute` | `topic`, `partition`: records not yet fetched (high watermark minus position), set after every poll; a partition handed to another worker disappears |
| `tandemetry_http_requests_total`, `tandemetry_http_request_duration_seconds` | `serve` | `method` (unknown methods as `OTHER`), `route` (the template, such as `/api/v1/metrics/cohorts`; any other path as `unmatched`), `status` (counter only) |
| `tandemetry_http_auth_failures_total` | `serve` | `route`: answers 401 or 403 for a missing or wrong credential |
| `tandemetry_http_rate_limited_total` | `serve` | `route`, `tier` (`client` before the key is checked, `key` after it): answers 429 |
| `tandemetry_rate_limit_store_failures_total` | `serve` | none; rate-limit decisions made (or refused, with `closed`) without the shared store in Redis, one per tier |
| `tandemetry_webhook_replays_total` | `serve` | none; signed deliveries answered 202 without publishing, the same body within the replay window |
| `tandemetry_webhook_ledger_failures_total` | `serve` | none; failed reads or writes of the delivery ledger in PostgreSQL, those deliveries published unchecked |
| `tandemetry_github_requests_total` | `normalize` (`backfill` counts but exposes nothing) | `status`: the HTTP status, `error` when no response arrived |
| `tandemetry_github_rate_limit_wait_seconds` | `normalize` | none; one observation per wait for a rate limit reset |
| `tandemetry_kafka_published_messages_total` | `serve`, `normalize` | `topic`, `outcome` (`ok` once the broker acknowledged, `failed`) |

No label carries a user, repository, delivery id or URL, so series stay few.

In containers (profile `app`) every worker serves its metrics on port 9464 of the compose network,
not published to the host, and Prometheus (`deploy/prometheus/prometheus.yml`) scrapes `serve`,
`normalize`, `consume` and `attribute` every 15 seconds. It keeps 15 days of samples in the
`prometheus-data` volume (`PROMETHEUS_RETENTION`). Grafana has it as the **Prometheus** data
source next to ClickHouse.

```bash
dc --profile app up -d --build --wait --wait-timeout 300
curl -s http://127.0.0.1:9090/api/v1/targets | python3 -c 'import json, sys; [print(t["labels"]["job"], t["health"]) for t in json.load(sys.stdin)["data"]["activeTargets"]]'
```

It prints the four jobs with `up`; open `http://localhost:9090/targets` for the same page. Try a
query at `http://localhost:9090/query` or in Grafana under **Explore → Prometheus**:

- `up`: 1 for every worker Prometheus reaches.
- `sum by (job) (rate(tandemetry_consumer_records_total[5m]))`: records per second per worker.
- `histogram_quantile(0.95, sum by (job, le) (rate(tandemetry_consumer_batch_duration_seconds_bucket[5m])))`:
  95th percentile batch time.
- `process_resident_memory_bytes`: memory per worker.
- `sum by (job) (tandemetry_consumer_lag_records)`: records each worker still has to read.
- `sum by (route, status) (rate(tandemetry_http_requests_total[5m]))`: requests per second on `serve`.
- `sum by (status) (increase(tandemetry_github_requests_total[1h]))`: GitHub calls in the last hour.
- `sum by (topic, outcome) (rate(tandemetry_kafka_published_messages_total[5m]))`: publishes per topic.

Without profile `app` the four targets show as down: Prometheus runs with the infrastructure and
waits for them.

Alert rules live in `deploy/helm/tandemetry/rules/`, shared with the chart (see
[Alerts on Kubernetes](#alerts-on-kubernetes)), and load with Prometheus; open
`http://localhost:9090/alerts`. `TandemetryAuthFailureSpike` fires after more than 20 answers
401/403 in 5 minutes for 5 minutes, `TandemetryRateLimitSpike` after more than 50 answers 429 per
tier, `TandemetryRateLimitStoreFailing` after 5 minutes of rate limits decided without Redis,
`TandemetryWebhookLedgerFailing` after 5 minutes of delivery-ledger failures (replay
protection off).

Four more watch the pipeline:

| Alert | Fires when |
| --- | --- |
| `TandemetryWorkerDown` (critical) | for 5 minutes, a process was gone (no target of its job has worked, as when Kubernetes replaces a pod and the new one never starts), was unreachable for most of the last 10 minutes or had restarted more than 3 times in 30 minutes. Gone and unreachable count only if it ran within the last 7 days, so a stack without profile `app` stays quiet. After a crash loop ends it can stay on for half an hour. After you stop the workers on purpose it stays on for up to 7 days |
| `TandemetryConsumerStalled` | records wait, but no batch finished for 30 minutes, also while `normalize` waits for a GitHub rate limit in the middle of a batch |
| `TandemetryConsumerLagGrowing` | for 15 minutes, more than 1000 records wait and the average of the last 30 minutes is no lower than that of the 30 before |
| `TandemetryRecordsRejected` | a worker moved a record to its [dead-letter topic](#dead-letters) in the last 15 minutes. If it moves one right after a restart and had moved as many before, the alert may show only briefly or not at all; the log has every one |

A worker measures its lag when it asks Kafka for records, and records it has already taken no longer
count. So one that is stuck on the last records of its queue shows no lag. `TandemetryWorkerDown`
catches it if it exits and restarts often enough. No rule sees `normalize` holding a small queue while
GitHub is unavailable: it retries for up to 100 minutes before it exits. Nor does any rule see it wait at
startup for GitHub to confirm the App, however long the queue: it has not joined Kafka yet and reports no lag.
Its log says `GitHub unavailable` or `GitHub rate limit` on every retry.

No Alertmanager ships, so they show only there and in Grafana until one is configured.
Change a rule, then test it and reload Prometheus:

```bash
docker run --rm -v "$PWD/deploy:/deploy:ro" -w /deploy/prometheus/tests --entrypoint promtool prom/prometheus:v3.17.0 test rules tandemetry.test.yml
dc restart prometheus
```

## Traces (OpenTelemetry)

`serve`, `normalize`, `consume` and `attribute` trace their work once
`TANDEMETRY_OBSERVABILITY__OTLP_ENDPOINT` names an OTLP/HTTP collector; spans go to `/v1/traces`
under it ([ADR-010](../docs/adr/010-observability.md)). Without it the tracer is a no-op: no
tracer provider, no export thread, no record headers. In containers (profile `app`) the endpoint is
`http://tempo:4318`: Tempo runs with the infrastructure, keeps traces in the `tempo-data` volume
for `TEMPO_RETENTION` (default `72h`) and reports no usage.

One webhook delivery is one trace across `serve` and `normalize`:

| Span | Process | Kind | Attributes |
| --- | --- | --- | --- |
| `POST /webhooks/github` | `serve` | server, always a new trace | `github.event`, `github.delivery`, `http.response.status_code`; error status on 5xx |
| `send raw.github` | `serve` | producer | `messaging.system`, `messaging.destination.name`, `messaging.operation.type` |
| `process raw.github` | `normalize` | consumer, child of `send raw.github` | the same, plus `messaging.destination.partition.id`, `messaging.kafka.offset` |
| `normalize` | `normalize` | internal; GitHub API calls and their retries happen inside | `github.event`, `github.delivery` |
| `send events.normalized` | `normalize` | producer, one per event | messaging attributes |
| `send raw.github.dlq` | `normalize` | producer, only for a [dead letter](#dead-letters) | messaging attributes |

`consume` and `attribute` read batches that mix many deliveries, so each batch is a trace of its
own: `process events.normalized` (consumer) with `messaging.batch.message_count` and
`tandemetry.batch.rejected_count`, linked to the trace of every record in it (up to
`TANDEMETRY_KAFKA__MAX_BATCH_RECORDS` links, so none is dropped), and a child `write` span for the
ClickHouse write (and the attribution, for `attribute`).

The W3C `traceparent` travels in the Kafka record headers, never in the event body, so `event_id`
deduplication is unchanged. A `traceparent` sent to the webhook is ignored. No span carries a
login, repository name or payload: a failure marks its span as an error with only the exception
type in `error.type`, never the message or stack, and attribute values stop at 256 characters
(headers of unsigned deliveries are recorded as sent). `backfill` and `publish-sample` are not
traced. The standard `OTEL_EXPORTER_OTLP_*` variables (headers, timeout, certificate) configure
the exporter, and FastAPI's own telemetry stays off even with `FASTAPI_OTEL_AUTO_CONFIGURE` set. A
collector that is down drops spans with a warning in the log; requests and records are processed
as usual.

Redeliver a pull request event from the App's **Recent Deliveries**, then open Grafana →
**Explore → Tempo** and run the TraceQL query `{resource.service.name="tandemetry-serve"}`: the
trace holds the spans above from `tandemetry-serve` and `tandemetry-normalize`. Query
`{resource.service.name="tandemetry-attribute"}` for the batches; a batch span's **Links** open
the delivery traces. The same from the shell:

```bash
curl -s -G http://127.0.0.1:3200/api/search --data-urlencode 'q={resource.service.name="tandemetry-serve"}' | jq '.traces[] | {traceID, rootTraceName}'
dc exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic events.normalized --max-messages 1 --property print.headers=true --property print.value=false
```

The second command waits for the next normalized record and prints
`traceparent:00-<trace id>-<span id of send events.normalized>-03`; a record published without
tracing prints `NO_HEADERS`. Host runs export to the same Tempo through its published port:
`TANDEMETRY_OBSERVABILITY__OTLP_ENDPOINT=http://127.0.0.1:4318 uv run tandemetry serve`. Spans
show up within a few seconds; right after Tempo starts, search can take up to a minute.

## API rate limits

The Metrics API (`/api/v1/*`) is limited twice ([ADR-011](../docs/adr/011-api-rate-limiting.md)):
per client address before the key is checked, then per key id. Webhooks are never limited.

| Variable | Default | Meaning |
| --- | --- | --- |
| `TANDEMETRY_API__RATE_LIMIT__CLIENT_PER_MINUTE` | 120 | sustained requests per client address (IPv6 per /64); 0 turns the tier off |
| `TANDEMETRY_API__RATE_LIMIT__KEY_PER_MINUTE` | 60 | sustained requests per key; 0 turns the tier off |
| `TANDEMETRY_API__RATE_LIMIT__BURST` | 20 | requests a full quota allows at once, up to 1000000; at least one second of the fastest tier (per minute / 60) |
| `TANDEMETRY_API__RATE_LIMIT__MAX_TRACKED_KEYS` | 100000 | keys kept in memory; past it the least recently used is forgotten |
| `TANDEMETRY_API__RATE_LIMIT__ON_REDIS_FAILURE` | `local` | with Redis: what to do without it, `local` limits per process, `closed` answers 503 |
| `TANDEMETRY_API__TRUSTED_PROXIES` | empty | addresses or networks whose `X-Forwarded-For` names the client, comma-separated; never `*`, or any client could choose its address |

Every successful answer says where the client stands, and a refusal says when to come back:

```bash
curl -si -H "Authorization: Bearer $TDM_KEY" http://127.0.0.1:8000/api/v1/metrics/cohorts | grep -i ratelimit
for i in $(seq 25); do curl -s -o /dev/null -w '%{http_code} ' http://127.0.0.1:8000/api/v1/metrics/cohorts; done
```

The first prints `RateLimit-Policy: "client";q=20;w=10` and `"key";q=20;w=20` with the remaining
requests in `RateLimit`; the loop prints about twenty `401` (the burst), then `429` with `Retry-After`. The
limits live in the memory of one `serve`. Several replicas share them in Redis
([ADR-018](../docs/adr/018-shared-rate-limit-state.md)), which the compose stack does not need:

| Variable | Default | Meaning |
| --- | --- | --- |
| `TANDEMETRY_REDIS__HOST` | empty | the Redis or Valkey primary; empty keeps the limits in memory |
| `TANDEMETRY_REDIS__PORT` | 6379 | |
| `TANDEMETRY_REDIS__USERNAME`, `TANDEMETRY_REDIS__PASSWORD` | empty | the ACL user |
| `TANDEMETRY_REDIS__SECURE`, `TANDEMETRY_REDIS__CA_FILE` | `false`, unset | TLS, verified by the system CAs or only by this one |
| `TANDEMETRY_REDIS__KEY_PREFIX` | `tandemetry` | separates installations on one Redis |
| `TANDEMETRY_REDIS__TIMEOUT_S` | 0.25 | longest wait before a request is decided without Redis |
| `TANDEMETRY_REDIS__RETRY_INTERVAL_S` | 5 | how long a failing Redis is left alone |

## Run the pipeline in containers

Profile `app` runs the same commands from the `tandemetry:dev` image (built from the repository's
`Dockerfile`): `migrate` once, then `serve`, `normalize`, `consume` and `attribute`. They reach Kafka and
ClickHouse by service name and take the ClickHouse credentials from `deploy/.env`, so no terminal
needs `source`. The GitHub App settings go in two git-ignored files, so that `serve`,
which takes requests from the internet, never holds the App key: `deploy/serve.env` has the webhook secret,
`deploy/normalize.env` the Client ID and the private key:

```bash
cp deploy/serve.env.example deploy/serve.env
cp deploy/normalize.env.example deploy/normalize.env
chmod 600 deploy/serve.env deploy/normalize.env
printf 'TANDEMETRY_GITHUB__PRIVATE_KEY="%s"\n' "$(cat /secure/path/tandemetry.pem)" >> deploy/normalize.env
```

Set the webhook secret in the first file and the Client ID in the second, then start the stack. `ps` should show `migrate` as `Exited (0)`, `serve` healthy, and `normalize`, `consume` and
`attribute` up:

```bash
dc --profile app up -d --build --wait --wait-timeout 300
dc --profile app ps -a
dc logs -f normalize consume attribute
```

The tunnel stays on the host (`cloudflared tunnel --url http://localhost:8000`) and the rest of
[Receive GitHub webhooks](#receive-github-webhooks) applies unchanged: the signed `curl` gets 202
and the ClickHouse and consumer-group queries show the result. Set the secret for that `curl`
from the file: `export $(grep WEBHOOK_SECRET deploy/serve.env)`.

**Moving from `deploy/app.env`.** Compose no longer reads it. Split it before the next `up`: without the two
files `serve` does not start, and GitHub does not redeliver on its own what it missed. This keeps the key as it is
and gives `serve` its other settings too. A `TANDEMETRY_KAFKA__*` line lands only in `normalize.env`; if you have
one, copy it into `serve.env` as well:

```bash
serve_settings='^TANDEMETRY_(API__|REDIS__|CLICKHOUSE__|POSTGRES__|GITHUB__(WEBHOOK_SECRET|REPLAY_|DELIVERY_))'
test -f deploy/app.env && (umask 077; grep -E "$serve_settings" deploy/app.env > deploy/serve.env; grep -vE "$serve_settings" deploy/app.env > deploy/normalize.env)
chmod 600 deploy/serve.env deploy/normalize.env
dc --profile app up -d --build --wait --wait-timeout 300
```

Once both are up, delete `deploy/app.env`: it still holds the key.

Backfill with the image (the `normalize` service carries the GitHub settings):

```bash
dc --profile app run --rm normalize backfill --installation <id> --repo <owner/name>
```

`normalize` checks the private key when it starts: a placeholder or broken key stops it with
`TANDEMETRY_GITHUB__PRIVATE_KEY is not an unencrypted PEM RSA private key`, before it reads a record.
Then `normalize` and `backfill` ask GitHub to confirm the App and log its name; check that it is yours. For a
made-up App set `TANDEMETRY_GITHUB__VERIFY_APP=false` in `deploy/normalize.env`, otherwise they refuse to start.

After a code change rebuild with `--build`; after editing `deploy/serve.env` or `deploy/normalize.env` run `up -d` again, which
recreates the containers (`restart` keeps the old environment).

The application containers run read-only, without Linux capabilities and with
`no-new-privileges`, as the chart's pods do ([ADR-014](../docs/adr/014-hardened-runtime.md)): only
`/tmp` (64 MB) is writable, so a `Read-only file system` error means a process writes elsewhere.

## Run on Kubernetes (k3d)

The Helm chart in `deploy/helm/tandemetry` installs the five commands on a cluster that already
has Kafka, ClickHouse and PostgreSQL ([ADR-013](../docs/adr/013-kubernetes-deployment.md)).
[k3d](https://k3d.io) runs a k3s cluster inside Docker, and `deploy/k3d/infrastructure.yaml` adds
single-replica Kafka, ClickHouse and PostgreSQL with the compose images. Install the tools once and
give Docker Desktop at least 6 GB. A small Redis lets the two `serve` replicas share their API rate
limits:

```bash
brew install k3d helm kubectl
```

Create the cluster and its two namespaces, and import the locally built image (k3s cannot see
your Docker images otherwise). `tandemetry` runs the application under the Pod Security Standard
`restricted`; `tandemetry-data` runs the data stores, whose upstream images start as root, under
`baseline` ([ADR-014](../docs/adr/014-hardened-runtime.md)):

```bash
k3d cluster create tandemetry --wait
kubectl apply -f deploy/k3d/namespaces.yaml
kubectl config set-context --current --namespace tandemetry
docker build -t tandemetry:dev .
k3d image import tandemetry:dev --cluster tandemetry
```

Install [KEDA](https://keda.sh), which scales `normalize`, `consume` and `attribute` on their
Kafka consumer lag (`deploy/k3d/values.yaml` turns `keda.enabled` on):

```bash
helm repo add kedacore https://kedacore.github.io/charts
helm upgrade --install keda kedacore/keda --version 2.21.2 --namespace keda --create-namespace --wait
```

The chart never holds a secret: it reads Secrets you create. Each command connects as its own
database user (`tandemetry_migrate`, `_consume`, `_attribute`, `_serve`), and the stores' admin
users stay in `tandemetry-data` for you. A pod reads Secrets only from its own namespace, so each
user's password goes into both: the store creates the user with it, the application logs in with
it. The ConfigMaps carry the same users file and roles script that compose mounts. These are local
throwaway values, the App key a freshly generated RSA key because `normalize` refuses to start
with one it cannot parse. GitHub does not know this App, so `deploy/k3d/values.yaml` sets
`github.verifyApp=false`. For a real GitHub App put its webhook secret, Client ID and the `.pem` file
instead (`--from-file=private-key=/secure/path/tandemetry.pem`), and add `--set github.verifyApp=true` to the
`helm` commands below:

```bash
kubectl create secret generic tandemetry-clickhouse -n tandemetry-data --from-literal=password="$(openssl rand -hex 24)"
kubectl create secret generic tandemetry-postgres -n tandemetry-data --from-literal=password="$(openssl rand -hex 24)"
kubectl create secret generic tandemetry-redis -n tandemetry-data --from-literal=password="$(openssl rand -hex 24)"
for user in clickhouse-migrate clickhouse-consume clickhouse-attribute clickhouse-serve postgres-migrate postgres-serve redis-serve; do
  password=$(openssl rand -hex 24)
  for namespace in tandemetry tandemetry-data; do
    kubectl create secret generic "tandemetry-$user" -n "$namespace" --from-literal=password="$password"
  done
done
kubectl create configmap clickhouse-users -n tandemetry-data --from-file=deploy/clickhouse/users.d/tandemetry.xml
kubectl create configmap postgres-roles -n tandemetry-data --from-file=deploy/postgres/roles.sql
kubectl create configmap redis-start -n tandemetry-data --from-file=deploy/redis/start.sh
kubectl create secret generic tandemetry-github --from-literal=webhook-secret="$(openssl rand -hex 32)" --from-literal=client-id=Iv1.local --from-literal=private-key="$(openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 2>/dev/null)"
```

The chart encrypts and authenticates every store connection by default (see
[Encrypted transport in production](#encrypted-transport-in-production)). The k3d stores are a
laptop demo, so `deploy/k3d/values.yaml` turns that off explicitly: Kafka is `PLAINTEXT`,
ClickHouse plain HTTP on 8123, Redis without TLS, and PostgreSQL `require` against the image's self-signed
certificate, which encrypts the connection without checking whom it reaches.

`deploy/k3d/traefik.yaml` turns on the Gateway API provider of the Traefik that k3s ships, so
the chart's `HTTPRoute` exposes `serve` through the `traefik-gateway` Gateway, and the k3d values
name the peers its NetworkPolicies allow (see [Expose serve and network policies](#expose-serve-and-network-policies)).

Start the data stores, wait until they are ready, then install the chart. `helm` first runs the
`kafka-topics` Job, then the `migrate` Job, and only then starts `serve`, `normalize`, `consume` and
`attribute`; `--wait` returns once every pod passes its readiness probe:

```bash
kubectl apply -f deploy/k3d/traefik.yaml
kubectl apply -f deploy/k3d/infrastructure.yaml
kubectl wait -n tandemetry-data --for=jsonpath='{.status.readyReplicas}'=1 statefulset/kafka statefulset/clickhouse statefulset/postgres --timeout=300s
kubectl wait -n tandemetry-data --for=condition=available deployment/redis --timeout=300s
kubectl wait -n tandemetry-data --for=condition=complete job/postgres-roles --timeout=300s
helm upgrade --install tandemetry deploy/helm/tandemetry -f deploy/k3d/values.yaml --wait --timeout 10m
kubectl get pods
```

Send a signed delivery through the Gateway, as GitHub would. In a second terminal:

```bash
kubectl port-forward -n kube-system svc/traefik 8000:80
```

Back in the first:

```bash
secret=$(kubectl get secret tandemetry-github -o jsonpath='{.data.webhook-secret}' | base64 -d)
body=tests/ingest/github/fixtures/pull_request_review.json
signature=$(openssl dgst -sha256 -hmac "$secret" -r < "$body" | cut -d' ' -f1)
curl -i localhost:8000/webhooks/github -H 'X-GitHub-Event: pull_request_review' -H 'X-GitHub-Delivery: k3d-1' -H "X-Hub-Signature-256: sha256=$signature" --data-binary @"$body"
password=$(kubectl get secret -n tandemetry-data tandemetry-clickhouse -o jsonpath='{.data.password}' | base64 -d)
kubectl exec -n tandemetry-data clickhouse-0 -- clickhouse-client --user tandemetry --password "$password" -d tandemetry -q "SELECT type, count() FROM events FINAL GROUP BY type"
```

`curl` prints `HTTP/1.1 202 Accepted`; a few seconds later the query prints `review 1`: the
delivery went Traefik → `serve` → `raw.github` → `normalize` → `events.normalized` → `consume` →
ClickHouse, every hop allowed by a NetworkPolicy. Only `/webhooks/github` and `/api/v1` pass the
Gateway: `curl -i localhost:8000/healthz` answers 404 from Traefik.
Other commands run in the pods, for example `kubectl exec deploy/tandemetry-serve -- tandemetry
api-keys create --name local --actor "$USER"` (the `serve` pod has the PostgreSQL settings) or
`kubectl exec deploy/tandemetry-normalize -- tandemetry backfill --installation <id> --repo
<owner/name>` with a real App.

See both replicas share one limit: 60 requests at once from one address, through the port-forward above:

```bash
seq 60 | xargs -P 20 -I{} curl -s -o /dev/null -w '%{http_code}\n' localhost:8000/api/v1/metrics/cohorts | sort | uniq -c
```

About twenty answers are `401` (the burst of one quota, plus two a second) and the rest `429`; separate limits
would let about forty through. Scale Redis away with
`kubectl scale -n tandemetry-data deployment/redis --replicas=0` and the same command shows that: the API
still answers, and each replica logs `rate limit store unavailable`. Bring it back with `--replicas=1`.

After a code change rebuild, import again and restart:

```bash
docker build -t tandemetry:dev .
k3d image import tandemetry:dev --cluster tandemetry
helm upgrade --install tandemetry deploy/helm/tandemetry -f deploy/k3d/values.yaml --wait
kubectl rollout restart deploy
```

`helm upgrade` runs `kafka-topics` and `migrate` again (both are safe to repeat). Remove
everything with `k3d cluster delete tandemetry`.

Watch KEDA scale a worker. `consume` writes thousands of events a second, so to make it fall
behind stop ClickHouse, then publish 5000 copies of the event the delivery above produced (the
same `event_id`, so ClickHouse keeps one). 5000 records over three partitions is ten times the
`consume` threshold of 500, so it scales to 3 replicas, the partition count; `attribute` reads the
same topic and also needs ClickHouse, so it scales too. The pods restart until ClickHouse is back,
which is expected here:

```bash
kubectl scale -n tandemetry-data statefulset/clickhouse --replicas=0
event=$(kubectl exec -n tandemetry-data kafka-0 -- /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic events.normalized --from-beginning --max-messages 1 2>/dev/null)
seq 5000 | EVENT="$event" awk '{print $0 "|" ENVIRON["EVENT"]}' | kubectl exec -i -n tandemetry-data kafka-0 -- /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic events.normalized --reader-property parse.key=true --reader-property key.separator='|'
kubectl get hpa --watch
```

`REPLICAS` of `keda-hpa-tandemetry-consume` goes from 1 to 3 within about 15 seconds. Press
Ctrl+C, bring ClickHouse back with `kubectl scale -n tandemetry-data statefulset/clickhouse --replicas=1`, and the
lag drains; five minutes later (the scale-down window) the workers are back to 1 replica.

Chart values worth knowing (all in `deploy/helm/tandemetry/values.yaml`): `kafka.bootstrapServers`,
`clickhouse.host` and `postgres.host` point at your data stores, and
`clickhouse.users.<command>` and `postgres.users.<command>` name the user each command connects as
(`username`) and the Secret holding its password (`passwordSecret.name`, `.key`); `github.existingSecret` names a Secret with the keys `webhook-secret`, `client-id` and
`private-key`; `kafka.topics.create=false` leaves topics to Strimzi or your platform team;
`serve.replicas`, `workers.<name>.replicas` and every `resources` block size the pods;
`keda.enabled` hands the workers to KEDA: `workers.<name>.replicas` becomes the minimum,
`kafka.topics.partitions` the maximum and `workers.<name>.lagThreshold` the records behind per
replica, `keda.scaleDownStabilizationSeconds` how long the lag must stay low before pods are
removed and `keda.kafkaVersion` the protocol version KEDA's Kafka client speaks; turning `keda.enabled` off again
removes the autoscalers and sets each worker back to `workers.<name>.replicas` at once; `serve.env`,
`workers.<name>.env` and `migrate.env` pass any other `TANDEMETRY_*` setting (a name the chart
already sets, such as `TANDEMETRY_API__PORT`, fails the render: change `serve.port` instead).
The chart runs `ghcr.io/tandemetry/tandemetry` at the chart's `appVersion`; `image.digest` pins it
to one immutable image, and [Verify the image](../docs/releasing.md#verify-the-image) shows how to
check its signature first. `image.repository` and `image.tag` point at your own registry instead.
`observability.otlpEndpoint` sends traces to your collector; `image.runAsUser` must be the
image's numeric user (10001), `kafka.topics.runAsUser` that of the Kafka image (1000), and
`tmp.sizeLimit` caps the only writable directory, `/tmp`. In production run the data stores
with an operator (Strimzi, CloudNativePG, the Altinity ClickHouse operator) or a managed service.

The topics keep one copy of each message by default, so losing one broker's disk loses webhooks
already confirmed to GitHub. On a Kafka cluster with three or more brokers set
`kafka.topics.replicationFactor=3` before the first install, because the Job does not change the
replication of topics that exist. After the install set `min.insync.replicas=2` on all four topics, so a
message is confirmed only once two brokers have it; Kafka 4 can ignore the value in a broker's own
configuration:

```bash
for topic in raw.github events.normalized raw.github.dlq events.normalized.dlq; do
  kafka-configs.sh --bootstrap-server <broker:port> --command-config admin.properties --alter --entity-type topics --entity-name "$topic" --add-config min.insync.replicas=2
done
```

Every pod runs as a numeric non-root user with no Linux capabilities, no privilege escalation,
the `RuntimeDefault` seccomp profile and a read-only root filesystem; only `/tmp` is writable.
Label the namespace you install into so Kubernetes refuses any pod that is not:

```bash
kubectl label namespace <namespace> pod-security.kubernetes.io/enforce=restricted pod-security.kubernetes.io/warn=restricted pod-security.kubernetes.io/audit=restricted
```

Pitfalls:
- **`helm upgrade --install` times out in a hook**: `kubectl logs job/tandemetry-kafka-topics` or
  `job/tandemetry-migrate`. Usually Kafka or ClickHouse was not ready yet: wait for the three pods
  and run the command again.
- **`ErrImageNeverPull`**: the image was not imported into this cluster; run `k3d image import`.
- **`CreateContainerConfigError`**: a Secret or key is missing; `kubectl describe pod` names it.
  The data stores read theirs from `tandemetry-data`, the application from `tandemetry`.
- **`pods … is forbidden: violates PodSecurity "restricted"`** in `kubectl get events`: a pod
  spec lost a security setting, or `image.runAsUser` names no numeric user; Kubernetes can only
  check `runAsNonRoot` against a number.
- **`Read-only file system`** in a log: the process writes outside `/tmp`. Point it at `/tmp`
  instead of making the root writable.
- **Clients log `Kafka topic … does not exist`**: the topics Job was skipped
  (`kafka.topics.create=false`) and nobody created them.
- **`helm upgrade --wait` hangs with KEDA on**: Helm also waits for each `ScaledObject` to be
  Ready. `kubectl describe scaledobject` shows why it is not; `no such host` means
  `kafka.bootstrapServers` is a short name that KEDA, in its own namespace, cannot resolve: use
  `kafka-0.kafka.<namespace>.svc.cluster.local:9092`.
- **`no matches for kind "ScaledObject"`**: KEDA is not installed, or set `keda.enabled=false`.
- **A pod stopped with exit code 130**: that is the normal stop. The image's `STOPSIGNAL SIGINT`
  makes Kubernetes send the signal the CLI handles, so it closes its Kafka clients and commits
  nothing half-done.
- **The webhook demo answers 404**: `deploy/k3d/traefik.yaml` was not applied, so Traefik has no
  Gateway and the `HTTPRoute` is not attached (`kubectl get httproute` shows no parent).

## Weekly report on Kubernetes

The chart runs the [weekly Slack report](#weekly-slack-report) as a CronJob, off until you turn it on. Create
an API key and a Secret with the keys `api-key` and `webhook-url`:

```bash
key=$(kubectl exec deploy/tandemetry-serve -- tandemetry api-keys create --name slack-report --expires-in-days 365 --actor "$USER")
kubectl create secret generic tandemetry-slack-report --from-literal=api-key="$key" --from-file=webhook-url=/secure/path/slack-webhook-url
helm upgrade --install tandemetry deploy/helm/tandemetry -f deploy/k3d/values.yaml --set slackReport.enabled=true --wait
```

`slackReport.schedule` (default `0 8 * * 1`, Monday 08:00) and `slackReport.timeZone` (`Etc/UTC`) set the
time. Do not schedule it before Monday 00:00 UTC has passed, or it reports the week before; moved to an earlier
hour on a day it already ran, it may run again. Run it now
instead of waiting; this posts to the channel:

```bash
kubectl create job --from=cronjob/tandemetry-slack-report slack-report-now
kubectl logs -f job/slack-report-now
```

A run that posted nothing is retried up to `slackReport.backoffLimit` times; one whose outcome is unknown
(exit code 3) is not, so the channel does not get the report twice. Alert on failed Jobs: an expired key
or a removed webhook shows only there.

## Alerts on Kubernetes

With the [Prometheus Operator](https://prometheus-operator.dev) the chart can add a `PodMonitor`, which has
Prometheus scrape the four long-running commands, and a `PrometheusRule` with the same
[alert rules](#service-metrics-prometheus) as compose. Both are off by default, because without the
operator's CRDs the install fails with `no matches for kind`.

On the k3d cluster, install the operator with a Prometheus:

```bash
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm upgrade --install monitoring prometheus-community/kube-prometheus-stack --version 96.9.5 --namespace monitoring --create-namespace --set grafana.enabled=false --set alertmanager.enabled=false --wait --timeout 10m
```

Write `monitoring-values.yaml`. This Prometheus picks up only resources labelled with its own release name, and
the NetworkPolicies must let it in:

```yaml
monitoring:
  podMonitor:
    enabled: true
    labels:
      release: monitoring
  prometheusRule:
    enabled: true
    labels:
      release: monitoring
networkPolicy:
  peers:
    scrapers:
      - namespaceSelector:
          matchLabels:
            kubernetes.io/metadata.name: monitoring
        podSelector:
          matchLabels:
            app.kubernetes.io/name: prometheus
```

```bash
helm upgrade --install tandemetry deploy/helm/tandemetry -f deploy/k3d/values.yaml -f monitoring-values.yaml --wait --timeout 10m
kubectl port-forward -n monitoring svc/monitoring-kube-prometheus-prometheus 9091:9090
```

Within a minute or two `http://localhost:9091/targets` shows the pods as `up` and `http://localhost:9091/alerts` lists the
groups `tandemetry-api` and `tandemetry-pipeline`.

- **No targets or no rules**: the labels do not match. Compare them with
  `kubectl get prometheus -A -o jsonpath='{.items[*].spec.podMonitorSelector}{.items[*].spec.ruleSelector}'`.
- **Targets are down with `connection refused` or a timeout**: `networkPolicy.peers.scrapers` does not match the
  Prometheus pod. An empty list fails the render, because then nothing could be scraped.
- **You scrape without the `PodMonitor`**: the rules find the processes by the `job` labels `serve`,
  `normalize`, `consume` and `attribute`. Set them in your own scrape configuration. Without them `TandemetryWorkerDown` never fires, and the other
  pipeline alerts add the workers together, so a busy one hides a stalled one.
- **Pods are scraped twice**: a Prometheus that also follows the `prometheus.io/scrape` annotations finds them
  a second time. Exclude them there.
- **Two installations in one Prometheus**: the rules do not tell them, or other jobs with these names, apart, so
  one can hide trouble in the other. Give each its own Prometheus.
- **Nobody is told**: alerts reach people only through an Alertmanager, which you connect to your Prometheus.

## Database users in production

Each command connects as its own user and holds only the grants it needs
([ADR-014](../docs/adr/014-hardened-runtime.md)); none of them is an admin. Compose and the k3d
recipe create them from `deploy/clickhouse/users.d/tandemetry.xml` and `deploy/postgres/roles.sql`.
On your own servers create them once as an admin.

| Command | ClickHouse | PostgreSQL |
| --- | --- | --- |
| `migrate` | `tandemetry_migrate`: create and drop tables and views, read, insert, set how long `events` are kept | `tandemetry_migrate`: owns the database and its tables |
| `consume` | `tandemetry_consume`: insert into `events` | — |
| `attribute` | `tandemetry_attribute`: read, insert into `events` and `pull_request_attributions` | — |
| `serve` | `tandemetry_serve`: read, with capped time, memory and rows | `tandemetry_serve`: read and write rows of `public`, no schema changes, no temporary tables, no access to the migration revision (schema `migrations`) |

ClickHouse, with your passwords in place of `<…>` (the grants name the database `tandemetry`;
replace it if `clickhouse.database` differs):

```sql
CREATE SETTINGS PROFILE tandemetry_serve SETTINGS readonly = 2 CONST, max_execution_time = 30 MIN 1 MAX 60, max_memory_usage = 2000000000 MIN 1 MAX 2000000000, max_result_rows = 1000000 MIN 1 MAX 1000000, max_concurrent_queries_for_user = 32 MIN 1 MAX 32;
CREATE USER tandemetry_migrate IDENTIFIED WITH sha256_password BY '<migrate password>';
CREATE USER tandemetry_consume IDENTIFIED WITH sha256_password BY '<consume password>';
CREATE USER tandemetry_attribute IDENTIFIED WITH sha256_password BY '<attribute password>';
CREATE USER tandemetry_serve IDENTIFIED WITH sha256_password BY '<serve password>' SETTINGS PROFILE 'tandemetry_serve';
GRANT CREATE TABLE, CREATE VIEW, DROP TABLE, DROP VIEW, SELECT, INSERT ON tandemetry.* TO tandemetry_migrate;
GRANT ALTER TTL ON tandemetry.events TO tandemetry_migrate;
GRANT INSERT ON tandemetry.events TO tandemetry_consume;
GRANT SELECT ON tandemetry.* TO tandemetry_attribute;
GRANT INSERT ON tandemetry.events TO tandemetry_attribute;
GRANT INSERT ON tandemetry.pull_request_attributions TO tandemetry_attribute;
GRANT SELECT ON tandemetry.* TO tandemetry_serve;
```

PostgreSQL: run the same script compose runs each time `postgres` starts, as an admin, with the two passwords exported from
your secret store. It is safe to repeat: it creates the roles or resets their passwords, makes
`tandemetry_migrate` the owner of the database and of every existing table (so an install that
migrated as another user moves over), and gives `tandemetry_serve` row access to the tables that
exist and to every table `tandemetry_migrate` creates later:

```bash
export POSTGRES_MIGRATE_PASSWORD POSTGRES_SERVE_PASSWORD
psql "host=<host> dbname=tandemetry user=<admin> sslmode=verify-full" --no-psqlrc --file deploy/postgres/roles.sql
```

Then put each password in the Secret the chart reads (`tandemetry-clickhouse-serve` and so on,
key `password`). With [External Secrets](https://external-secrets.io) the operator writes them from
your vault; one per user:

```yaml
apiVersion: external-secrets.io/v1
kind: ExternalSecret
metadata:
  name: tandemetry-clickhouse-serve
spec:
  secretStoreRef:
    kind: ClusterSecretStore
    name: <your store>
  target:
    name: tandemetry-clickhouse-serve
  data:
    - secretKey: password
      remoteRef:
        key: <path of the serve password>
```

Pitfalls:
- **`must be able to SET ROLE "tandemetry_migrate"`** from the script: the admin of a managed
  PostgreSQL is not a superuser. Run `GRANT tandemetry_migrate TO <admin> WITH SET TRUE;` once,
  then the script again.
- **`permission denied for table …`** in `serve` after a migration you ran by hand as another
  user: that user owns the new table. Run the roles script again.
- **`Not enough privileges`** from ClickHouse names the missing grant: compare the user's grants
  with the table above (`SHOW GRANTS FOR tandemetry_serve`). Every user gets it when
  `CLICKHOUSE_DB` or `clickhouse.database` is not `tandemetry`: the grants name that database.
- **`invalid command \getenv`**: the script needs psql 15 or newer on your side.
- **The passwords appear in the server log** when it logs DDL (`log_statement=ddl` or `all`,
  pgaudit): the script sets them with `ALTER ROLE … PASSWORD`. Turn statement logging off for that
  session, or set the passwords with psql's `\password` instead.

## Encrypted transport in production

With the default values every command reaches the stores over TLS, checks the server's
certificate and host name, and logs in as its own user
([ADR-014](../docs/adr/014-hardened-runtime.md)):

| Store | Default | Values |
| --- | --- | --- |
| Kafka | `SASL_SSL` with SCRAM-SHA-512, one user per command | `kafka.securityProtocol`, `kafka.saslMechanism`, `kafka.users.<command>`, `kafka.caSecret` |
| ClickHouse | HTTPS on 8443 | `clickhouse.secure`, `clickhouse.port`, `clickhouse.caSecret` |
| PostgreSQL | `verify-full` | `postgres.sslMode` (`verify-full`, `require`, `prefer`), `postgres.caSecret` |
| Redis, if enabled | TLS on 6379 | `redis.secure`, `redis.port`, `redis.caSecret` |

Without a `caSecret` the clients trust the image's system CAs, which covers managed services
with public certificates. For a private CA put its certificate in a Secret with the key `ca.crt`
(the key cert-manager writes) in the release namespace and name it; the chart mounts it read-only
in exactly the pods that talk to that store, and into KEDA's trigger:

```bash
kubectl create secret generic tandemetry-kafka-ca --from-file=ca.crt=/secure/path/kafka-ca.crt
helm upgrade --install tandemetry deploy/helm/tandemetry --set kafka.caSecret=tandemetry-kafka-ca
```

Kafka users, one SCRAM credential each, created by a broker admin (Strimzi: a `KafkaUser` with
`authentication.type: scram-sha-512` writes the `password` key itself; name its Secret in
`kafka.users.<command>.passwordSecret`):

```bash
for user in topics serve normalize consume attribute replay; do
  /opt/kafka/bin/kafka-configs.sh --bootstrap-server <broker:port> --command-config admin.properties \
    --alter --entity-type users --entity-name "tandemetry_$user" --add-config "SCRAM-SHA-512=[password=<$user password>]"
done
```

Then put each password in the Secret the chart reads (`tandemetry-kafka-serve` and so on, key
`password`), as for the database users. The chart grants nothing on the broker. With an
authorizer on, each user needs:

| User | Used by | Grants |
| --- | --- | --- |
| `tandemetry_topics` | the `kafka-topics` Job | Create, Describe, DescribeConfigs and AlterConfigs on `raw.github`, `events.normalized` and their `.dlq` topics |
| `tandemetry_serve` | `serve` | Write and Describe on `raw.github` |
| `tandemetry_normalize` | `normalize`, its KEDA trigger | Read on `raw.github`, Write on `events.normalized` and `raw.github.dlq`, Read on group `tandemetry-normalizer` |
| `tandemetry_consume` | `consume`, its KEDA trigger | Read on `events.normalized`, Write on `events.normalized.dlq`, Read on group `tandemetry-clickhouse` |
| `tandemetry_attribute` | `attribute`, its KEDA trigger | Read on `events.normalized`, Write on `events.normalized.dlq`, Read on group `tandemetry-attribution` |
| `tandemetry_replay` | the `replay` Jobs | Read on both `.dlq` topics, Write on `raw.github` and `events.normalized`, Read on group `tandemetry-replay` |

**Upgrading to dead-letter topics.** Workers check at start that their dead-letter topic exists, so before
the upgrade grant the new rights above and create the `tandemetry_replay` user and its Secret. With
`kafka.topics.create=false` create the two `.dlq` topics too, with `max.message.bytes` 65536 above
`kafka.maxMessageBytes` and the retention you want.

On Kubernetes a replay is a suspended CronJob that never runs by itself. Start it by hand:

```bash
kubectl create job --from=cronjob/tandemetry-replay-raw replay-raw-1
kubectl logs -f job/replay-raw-1
```

`tandemetry-replay-events` is the one for `events.normalized.dlq`. Every run needs a new Job name.
`kafka.topics.deadLetters.retentionDays` sets how long dead letters are kept.

KEDA reads each worker's lag as that worker's user: the chart renders a `TriggerAuthentication`
per worker that takes the password from the same Secret and the user name from the
`<release>-kafka-usernames` ConfigMap, because KEDA reads parameters only from Secrets and
ConfigMaps.

Pitfalls:
- **`CERTIFICATE_VERIFY_FAILED … unable to get local issuer certificate`**: the server's
  certificate comes from a CA the pod does not trust. Set that store's `caSecret`.
- **`Hostname mismatch` or `certificate is not valid for …`**: `kafka.bootstrapServers`,
  `clickhouse.host` or `postgres.host` is not a name in the certificate. Use the name it was
  issued for, not a short service name or an IP.
- **`SaslAuthenticationFailed … invalid credentials`**: the user has no credential for the
  mechanism in `kafka.saslMechanism` (SCRAM-SHA-256 and SCRAM-SHA-512 are separate), or the
  password differs.
- **Kafka clients hang or log `Unable to bootstrap`**: `kafka.bootstrapServers` points at a
  plaintext listener. Use the broker's `SASL_SSL` listener port.
- **`the Kafka username and password must not contain a quote, backslash or line break`** from the
  `kafka-topics` Job: the Kafka CLI reads them from a properties file. Generate another password
  (`openssl rand -hex 24`).
- **`x509: certificate signed by unknown authority`** in the `keda-operator` log, and
  `helm upgrade --wait` hanging: KEDA's trigger does not trust the broker. Set `kafka.caSecret`.
- **ClickHouse fails with `Connection reset` or `wrong version number`**: `clickhouse.secure` and
  `clickhouse.port` disagree. 8443 is the HTTPS port, 8123 plain HTTP; set both.
- **`ca_file needs …`** at startup or **`… caSecret needs …`** from the render: a CA is set for a
  transport that would never use it, for example `postgres.sslMode=require`, which does not check
  certificates.
- **`require` is not protection**: it encrypts but accepts any certificate, so whoever answers on
  the store's address gets the password. The k3d PostgreSQL uses it with the image's built-in
  certificate, whose key is the same in every copy of the image.

## Several serve replicas

Each `serve` limits the API in its own memory, so before `serve.replicas` goes above 1 the chart asks for a
decision: `redis.enabled=true` shares the limits, `false` lets every replica allow the full quota. It
fails the render until you choose, also when you upgrade an installation that already has several replicas.

Redis and Valkey both work (tested with 8.12 and 9.2), as one primary endpoint, not Redis Cluster. Create the
user `serve` connects as; it may run only the limiter's commands on its own keys. With another
`redis.keyPrefix` change the pattern too:

```
ACL SETUSER tandemetry_serve on ><password> resetchannels ~tandemetry:ratelimit:* -@all +evalsha +script|load +get +set +time
```

Persist it with `ACL SAVE` or in your operator's configuration. The data lives for seconds, so turn persistence off,
and set `maxmemory` with the policy `volatile-ttl`, which drops the keys closest to a full quota first. Put
the password in the Secret `tandemetry-redis-serve` (key `password`) and add:

```yaml
serve:
  replicas: 2
redis:
  enabled: true
  host: redis.example.internal
networkPolicy:
  peers:
    redis:
      - ipBlock: {cidr: 10.20.0.0/24}
```

Pitfalls:
- **`serve` stops with `Redis at …`**: the password, the user's permissions or the certificate is wrong. An
  unreachable Redis does not stop it.
- **`rate limit store unavailable` in the log** and the alert `TandemetryRateLimitStoreFailing`: `serve` limits per
  replica until Redis answers in time. Look at Redis, `networkPolicy.peers.redis` and `TANDEMETRY_REDIS__TIMEOUT_S`.
- **`OutOfMemoryError`** there: Redis is full and `maxmemory-policy` is `noeviction`.

## Expose serve and network policies

The chart publishes nothing outside the cluster unless you ask, and then only the two paths
GitHub and API clients use: `/webhooks/github` (exact) and `/api/v1` (prefix). TLS ends at your
edge, with your platform's certificate ([ADR-014](../docs/adr/014-hardened-runtime.md)).

With [Gateway API](https://gateway-api.sigs.k8s.io), name the HTTPS listener of your Gateway:

```yaml
edge:
  httpRoute:
    enabled: true
    parentRefs:
      - name: <gateway>
        namespace: <gateway namespace>
        sectionName: https
    hostnames: [tandemetry.example.com]
```

Behind the edge every request reaches `serve` from the edge's address. Set `serve.trustedProxies`
to the edge pods' range (the k3d values use the k3s pod network, `10.42.0.0/16`) so `serve` takes
the client from `X-Forwarded-For`: otherwise all API clients share one per-client rate-limit
bucket and the audit log shows only the proxy.

On a cluster without Gateway API use an Ingress instead; it needs a TLS Secret, there is no
plain-HTTP variant:

```yaml
edge:
  ingress:
    enabled: true
    className: nginx
    host: tandemetry.example.com
    tlsSecret: tandemetry-tls
```

NetworkPolicies are on by default (`networkPolicy.enabled`). Every pod of the release starts from
deny-all, then each command may resolve DNS (`networkPolicy.dns`, by default CoreDNS in
`kube-system`) and reach only what it uses, on the ports the chart already knows:

| Pod | May receive from | May connect to |
| --- | --- | --- |
| `serve` | `edge` and `slack-report` (if enabled) on the HTTP port, `scrapers` on the metrics port | Kafka, ClickHouse, PostgreSQL, Redis (if enabled), `otlp` |
| `normalize` | `scrapers` on the metrics port | Kafka, GitHub on 443, `otlp` |
| `consume`, `attribute` | `scrapers` on the metrics port | Kafka, ClickHouse, `otlp` |
| `slack-report`, if enabled | — | `serve` on the HTTP port, `networkPolicy.slack` on 443 |
| `migrate` Job | — | ClickHouse, PostgreSQL |
| `kafka-topics` Job, `replay` Jobs | — | Kafka |

The chart cannot know where those peers are, so you name them as standard NetworkPolicy peers
(`podSelector`, `namespaceSelector`, `ipBlock`). The stores are required; for `edge`, `scrapers`
and, with `observability.otlpEndpoint` set, `otlp`, write `[]` to allow nobody. An unset peer
fails the render by name. For example, Strimzi, CloudNativePG, the Altinity operator and a
Prometheus in `monitoring`:

```yaml
networkPolicy:
  peers:
    kafka:
      - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: kafka}}
        podSelector: {matchLabels: {strimzi.io/cluster: <cluster>, strimzi.io/kind: Kafka}}
    clickhouse:
      - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: clickhouse}}
        podSelector: {matchLabels: {clickhouse.altinity.com/chi: <installation>}}
    postgres:
      - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: postgres}}
        podSelector: {matchLabels: {cnpg.io/cluster: <cluster>}}
    edge:
      - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: <gateway namespace>}}
    scrapers:
      - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: monitoring}}
        podSelector: {matchLabels: {app.kubernetes.io/name: prometheus}}
    otlp: []
```

For a managed store outside the cluster use an `ipBlock` with its address range. GitHub is
`networkPolicy.github`: by default any public IPv4 address on 443, because standard
NetworkPolicy cannot match `api.github.com` by name; narrow it to [GitHub's published
ranges](https://api.github.com/meta) or to your egress proxy. GitHub Enterprise Server on a
private address needs its own `ipBlock` here, as the default leaves private ranges out. `networkPolicy.slack` has the same
default for the Slack webhook. KEDA's operator reads the lag from
its own namespace and needs no policy here, but a policy on the Kafka side must let it in.

Pitfalls:
- **Nothing is enforced** on a CNI without NetworkPolicy support (plain Flannel, kindnet): the
  objects are accepted and ignored. k3s, Calico, Cilium and the cloud CNIs enforce them. Check
  with a pod that should be refused, as below.
- **`connection refused` or a timeout** from a pod after enabling the policies: a peer selector
  does not match. Compare the labels: `kubectl get pods -n <namespace> --show-labels`.
- **DNS fails (`Temporary failure in name resolution`)**: your cluster's DNS pods do not carry
  `k8s-app: kube-dns` in `kube-system`. Set `networkPolicy.dns`.
- **Probes fail**: the policies rely on the CNI allowing traffic from the node to its pods, as k3s
  and the common CNIs do.
- **The edge is refused although `edge` names its namespace**: an ingress controller with
  `hostNetwork: true` connects from the node's address, which no `namespaceSelector` matches. Use
  an `ipBlock` with the nodes' range.
- **Consumers time out after connecting**: clients reach the brokers on the ports they advertise,
  and the policies open only the ports in `kafka.bootstrapServers`. List a server on each
  advertised port, or make the listeners advertise the bootstrap port.
- **`helm uninstall` leaves `<release>-migrate` and `<release>-kafka-topics` NetworkPolicies**:
  they are hooks, created before the Jobs so the Jobs are fenced from the first install, and Helm
  does not track hooks. They only match pods that no longer exist. Remove them with
  `kubectl delete networkpolicy -l app.kubernetes.io/instance=<release>`. The same holds after an
  upgrade that turns `networkPolicy.enabled` or `kafka.topics.create` off: the old hook policies
  keep fencing the Jobs with the old peers until you delete them.
- **The route is `Accepted: False` (`NotAllowedByListeners`)**: the Gateway listener does not
  admit routes from the release namespace. Its `allowedRoutes.namespaces` must include it.

Check a refusal in k3d: `serve` may not call GitHub, `normalize` may:

```bash
probe='import socket, sys; socket.create_connection((sys.argv[1], 443), timeout=5); print("open")'
kubectl exec deploy/tandemetry-normalize -- python -c "$probe" api.github.com
kubectl exec deploy/tandemetry-serve -- python -c "$probe" api.github.com
```

The first prints `open`, the second fails with `ConnectionRefusedError`.

## Stop and reset

```bash
dc --profile app down    # stop the application containers too
dc down                  # stop, keep data
dc down -v               # stop and delete all data volumes
```

## Pitfalls

- **`metrics listener on 127.0.0.1:9464: … Address already in use`**: another process holds the
  port, often a second worker started with the same `TANDEMETRY_OBSERVABILITY__METRICS_PORT`.
  Give each worker its own port.
- **A target is `down` with "no such host"**: that worker is not running in a container. Host
  runs (`uv run tandemetry …`) are not scraped; use profile `app`.
- **Port 5432 already in use** (a local PostgreSQL): set `POSTGRES_HOST_PORT` in `deploy/.env`
  to a free port, e.g. `15432` (installers often take 5433 for a second version). Variables
  exported in your shell override `deploy/.env`, so after `source deploy/.env` re-source it or
  `unset POSTGRES_HOST_PORT` once you edit the file.
- **Changed passwords have no effect** on existing data: the database reads them only when the
  volume is first created. Run `dc down -v` after editing credentials.
- **Kafka data persists** in the `kafka-data` volume, so topics and messages survive restarts.
- **Connecting to Kafka from the host on 9092 fails**: use `localhost:29092`.
- **`Kafka topic … does not exist at …: create it first`**: the topic name in a
  `TANDEMETRY_KAFKA__*_TOPIC` variable has a typo, or the topics were never created. The `kafka` start
  hook creates `raw.github`, `events.normalized` and their `.dlq` topics with `dc up -d --wait`; create
  any other topic with `kafka-topics.sh --create` first. Listing topics to check never creates one.
- **Memory**: give Docker Desktop at least 4 GB.
- **`report slack` says `HTTP 401`**: the API key expired or was revoked. Create a new one and replace it in
  `deploy/report.env` or the `tandemetry-slack-report` Secret.
- **Any command, `--help` included, stops with `tandemetry: TANDEMETRY_…: …`**: a setting is invalid, for example
  `TANDEMETRY_API__TRUSTED_PROXIES: Value error, name the proxies: …` or a custom catalog path
  that does not exist. Settings are checked before any command runs; the value is never printed.
- **Every webhook gets 401**: the secret differs from the App's, or something between GitHub and
  `serve` re-encoded the body. The signature covers the exact bytes GitHub sent.
- **`Authentication failed` for user `default`** from `migrate` or `consume`, or `normalize`
  asking for `TANDEMETRY_GITHUB__CLIENT_ID`: this terminal has not run `source ~/.tandemetry.env`.
- **The App's install page does not list a repository**: the repository belongs to an
  organization and the App to your personal account; transfer the App, see
  [docs/github-app.md](../docs/github-app.md#1-create-the-app).
- **Deliveries fail right after restarting `cloudflared`**: the tunnel URL changed; update the
  App's Webhook URL and **Redeliver**.
- **An extra `pull_request` with no matching delivery**: an earlier `publish-sample` message.
  It stays in `events.normalized` (the Kafka volume persists) and `consume` stores it like any
  other event.
- **`normalize` or `backfill` stops with `did not confirm the App`**: `HTTP 404` means GitHub knows no App
  with this Client ID; `HTTP 401` means the key is not this App's or was revoked, the Client ID is malformed, or
  the clock is more than a minute ahead or nine minutes behind. Nothing was read from Kafka.
- **`normalize` stops with `HTTP 401` later**: the key was revoked while it ran.
- **`normalize` or `backfill` stops with `GitHub requests not done within 6000s`**: GitHub stayed rate limited
  or unavailable. Start `normalize` again: it retries the batch, or, if it was still starting, has read nothing.
  Start `backfill` again with the last `--since` it printed, if any.
- **Large deliveries get 503, or `normalize` stops on a large push, on an older stack**:
  `raw.github` or `events.normalized` was created before `max.message.bytes` was set. Run
  `dc restart kafka`; its start hook applies the limit. A plain `dc up -d --wait` leaves a running
  `kafka` as it is and does not run the hook again.
- **`up` fails with `kafka did not answer on localhost:9092` or a Kafka tool's stack trace**: the
  `kafka` start hook failed. `up` prints the hook's output; `dc logs kafka` shows only the broker.
  Check `KAFKA_TOPIC_PARTITIONS` (at least 1) and `KAFKA_MAX_MESSAGE_BYTES` in `deploy/.env`, then
  `dc up -d --wait` again; the hook is safe to repeat.
- **`env_file` is rejected or `post_start` is unknown**: update Docker Compose to v2.30 or newer.
- **`serve` container exits with "address already in use"**: a host `uv run tandemetry serve`
  holds port 8000. Stop the host processes before `--profile app up`; host and container
  `normalize` / `consume` would also share a consumer group and split the partitions.
- **`normalize` stops with `TANDEMETRY_GITHUB__PRIVATE_KEY is not an unencrypted PEM RSA private
  key`**: the value is a placeholder, a public key or a key with a passphrase, or it lost its
  newlines (`deploy/normalize.env` holds a literal `\n`). Write the `.pem` GitHub generated with the
  `printf` line above (double quotes). A passphrase or a non-RSA key is named after the colon;
  anything else reads `not a PEM private key`. The key itself is never printed. The check runs before Kafka is opened, so no offset needs resetting afterwards.
- **Every `dc` command stops with `GRAFANA_ADMIN_PASSWORD` or `CLICKHOUSE_GRAFANA_PASSWORD`
  missing**: `deploy/.env` predates Grafana; copy both lines from `deploy/.env.example` and run
  `dc up -d --wait --force-recreate clickhouse grafana`. The data volumes stay.
- **Grafana's data source says `Authentication failed` for `grafana`**: ClickHouse reads
  `CLICKHOUSE_GRAFANA_PASSWORD` only when its container is created. After changing it, run
  `dc up -d --wait --force-recreate clickhouse grafana`.
- **Grafana's queries fail with `ACCESS_DENIED` after renaming the database**: the grant in
  `deploy/clickhouse/users.d/grafana.xml` names `tandemetry`; change it with `CLICKHOUSE_DB`.
- **A dashboard or data source edited in the UI is gone after a restart**, or saving says
  "Cannot save provisioned dashboard": provisioned objects are rebuilt from `deploy/grafana/`.
  Change the files instead; **Save as** a copy works for experiments, but the copy is lost when
  the container is recreated.
- **Dashboards are missing after pulling this change**: the running container predates the
  dashboard mounts. Run `dc up -d --wait --force-recreate grafana`.
- **A panel says "No data"**: the time range holds no pull requests, or the chosen repository
  has none in it. Widen the range (top right) or choose **All**.
- **Grafana and the plugin are upgraded together**: bump `FROM` and `CLICKHOUSE_PLUGIN_VERSION`
  in `deploy/grafana/Dockerfile` in one change, then `dc up -d --wait --build grafana`.
- **`serve` or `normalize` keeps restarting**, or `up --wait` fails:
  `deploy/serve.env` or `deploy/normalize.env` is missing or incomplete; `dc logs serve normalize` names the variable. A worker
  that restarts because a store is down recovers on its own once the store is back.
