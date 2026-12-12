# Code-quality review 2026-12-12

Scope: every module in `src/` and `tests/`, plus project config, at the end of week 5. Unlike the
[milestone audit](2026-12-12.md), which hunts bugs, this review judges the code against the
standards in `CLAUDE.md`: SOLID and small units, dependency injection, ports and adapters, no
comments, one-line docstrings on public APIs only, no dead code, YAGNI, KISS and DRY. Three
independent reviewers read one area each: `ingest/` and `events/`; `attribution/`, `storage/` and
`metrics/` (SQL included); `api/`, `cli`, settings and tooling.

**Verdict:** no hard-rule violations, no dead code, no comments, one-line docstrings throughout,
ports and adapters in place, fakes over mocks. What five weeks of features left behind was
duplication (models, queries, loaders, publishers and above all test helpers) and a 467-line
`cli.py` doing five jobs.

## Findings and resolution

| # | Severity | Finding | Resolution |
| --- | --- | --- | --- |
| 1 | Should | Kafka/ClickHouse/GitHub error mapping copied in six commands | `reported_failures` context (#69) |
| 2 | Should | `cli.py` mixed framework, seven commands, settings wiring, adapters and `main` | package `cli/` with one module per command group (#69) |
| 3 | Should | `migrate --help` hid the rework ignore sync | help text names it (#69) |
| 4 | Should | `app_name` setting changed only labels; `Cli` depended on all settings for it | removed; `Cli(version, commands)` (#69) |
| 5 | Should | invalid settings ended in a pydantic traceback | one line per variable, never the value, exit 1 (#69) |
| 6 | Should | `CohortWeek`/`AgentWeek` and their queries repeated 15 fields | `WeekMetrics` base; a test keeps each static query in step with its row (#70) |
| 7 | Should | 14-day window and revert pattern repeated in the outcomes view | named once in `WITH` (#70) |
| 8 | Should | two identical YAML loaders doing I/O in domain modules | `yaml_files.load_yaml_model` (#70) |
| 9 | Should | two identical Kafka publishers, one without a unit test | `KafkaRepositoryPublisher[Message]`, both kinds tested (#70) |
| 10 | Should | `max.poll.interval.ms` hard-coded for `consume` and `attribute` | `TANDEMETRY_KAFKA__MAX_POLL_INTERVAL_MS` (#70) |
| 11 | Should | `mapper._event` re-caught what `@_validated` already maps | removed (#70) |
| 12 | Should | `InvalidWebhookError` lived in the mapper, imported by the API for it alone | moved to `ports.py` (#70) |
| 13 | Should | test fakes, builders and constants copied across about fifteen files | `tests/fakes.py`, `tests/builders.py`, `tests/storage/fakes.py`, `tests/ingest/github/{fakes,support}.py`; no test module imports another (this PR) |
| 14 | Should | `ClickHouseReworkIgnoreStore` had no unit test | `tests/storage/test_clickhouse_rework.py` (this PR) |
| 15 | Could | webhook routes as closures, metrics router and bearer as module singletons | `webhook_router` / `metrics_router` factories (#69) |
| 16 | Could | token length rule lived in `ServeCommand` | `ApiSettings` validator (#69) |
| 17 | Could | `VersionProvider` Protocol and class around one call | `Cli(version: str)` (#69) |
| 18 | Could | `RetryPolicy` built from four positional floats | keyword arguments (#69) |
| 19 | Could | range errors always pointed at `from` | `loc: ["query"]`, tested (#69) |
| 20 | Could | compose repeated the Kafka message size | `KAFKA_MAX_MESSAGE_BYTES` shared (#69) |
| 21 | Could | `Clock`/`utc_now` in the HTTP transport, copied in attribution | `tandemetry/clock.py` (#70) |
| 22 | Could | `DomainModel` in the payload module, so raw webhooks depended on payloads | `events/model.py` (#70) |
| 23 | Could | attributor wired inside a storage adapter | wired in `cli/streams.py` (#69) |
| 24 | Could | built-in file paths given twice | loaders' defaults only (#69) |
| 25 | Could | public helpers used once, a duplicated constant and action name, a double sort, `_check_runs` repeating `_fetch` | made private, reused, sorted once, `_fetch` generic over its key (#70) |
| 26 | Could | `Event` docstring untrue; `run_once` and `receive` undocumented | fixed (#70) |
| 27 | Could | Kafka integration test of backfill inside the unit test file | `test_backfill_integration.py` (this PR) |
| 28 | Could | cohort/agent metric and outcome views near-copies | deferred to #59: the per-repository breakdown moves them to `GROUP BY GROUPING SETS` |

Kept on purpose: reader SQL stays as two static queries rather than generated from the models,
because a generated query trips ruff's SQL-injection rule (S608) even with constant input; the
model/query consistency test covers the drift that generation would have prevented.

Not checked: `.claude/` skills and agents, research scripts, prose in `docs/`.
