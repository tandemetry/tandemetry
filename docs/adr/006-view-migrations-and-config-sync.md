# ADR-006: View migrations are edited in place; `migrate` syncs view configuration

- Status: Accepted
- Date: 2026-12-11

## Context
ADR-004 makes ClickHouse migrations forward-only files that all run on every `migrate`. Metric
views (ADR-005) hold no data and are created with `CREATE OR REPLACE VIEW`, so a second file that
redefines a view only duplicates its SQL, and the earlier file must keep compiling. Rework
detection also needs deployment configuration at read time: the list of paths that never count as
rework (built-in lock files and changelogs, extended by a deployment's YAML file). ClickHouse
checks the tables a view reads when the view is created.

## Decision
Edit view migration files in place and renumber them when a table they read must be created
first; table migrations stay forward-only. Configuration that views read is stored in a ClickHouse
table and written by `tandemetry migrate` after the DDL, one row per run, and views read the newest
row (`argMax(…, synced_at)`), so re-running `migrate` is idempotent and removing an entry takes
effect on the next run.

## Amendment (2026-12-13, #59)
Merging views leaves their old names behind in deployed databases, and a manual drop step does
not reach Helm installs. Removing a view is therefore a migration too: an idempotent
`DROP VIEW IF EXISTS` file, numbered after the views it replaces. Rejected: dropping every view no
file defines, which would also drop views a deployment created itself.

## Consequences
- + One definition per view; changing the configuration needs `migrate` only, no replay.
- + Views keep working on history already stored, since nothing is filtered at insert time.
- − Editing the YAML does nothing until `migrate` runs; the Helm migration Job must mount the file.
- − Concurrent `migrate` runs with different files: the last one wins.
- − Renumbering is safe only without a `schema_migrations` table; when ADR-004 adds it, view files
  must be marked as re-runnable.
- A view is removed by a migration file `DROP VIEW IF EXISTS <names>` (one statement), which
  keeps running on every `migrate`; a later view may reuse a dropped name only after that file
  drops the name from its list.
- Rejected: a new file per view change — duplicated SQL; filtering paths at insert time — loses
  data and needs a replay to change the list; templated view SQL — turns the migrator into a
  template engine.
