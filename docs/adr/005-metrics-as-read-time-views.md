# ADR-005: Metrics as read-time ClickHouse views

- Status: Accepted
- Date: 2026-12-11

## Context
ADR-002 plans materialized views for metrics. Every metric is split by the cohort of a pull
request, and that cohort can change after the fact: a commit that arrives later re-attributes a
pull request (human → agent, agent → mixed). An insert-time materialized view fixes the cohort
when an event is inserted and never moves it, and `events` receives every event twice (`consume`
and `attribute`), so its aggregates would also need duplicate-safe states. v0.1 volume is
thousands of pull requests a year per installation.

## Decision
Define metrics as plain views, created by migrations with `CREATE OR REPLACE VIEW`: one row per
pull request from `events` with idempotent aggregates (`min`, `max`, sets) joined to
`pull_request_attributions FINAL`, and weekly views on top. When reads get slow, add a refreshable
materialized view (`REFRESH EVERY …`) over the same query; it recomputes the full result, so
re-attribution stays correct.

## Consequences
- + Re-attribution and duplicate events never skew a number; no backfill of aggregate state.
- + One SQL definition per metric, readable by Grafana and the Metrics API alike.
- − Every read scans events and merges attributions with `FINAL`; fine at v0.1 volume, with
  refreshable views as the next step.
- Rejected: insert-time materialized views (also with AggregatingMergeTree) — the cohort is frozen
  at insert time.
