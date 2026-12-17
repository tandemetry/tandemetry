# ADR-012: PostgreSQL migrations with Alembic, forward-only and expand/contract

- Status: Accepted
- Date: 2026-12-17

## Context
PostgreSQL holds configuration state, starting with API keys (ADR-008), and will gain tables with
every security and product feature. ClickHouse keeps numbered SQL files (ADR-004) because its DDL
is not transactional; PostgreSQL has transactional DDL and SQLAlchemy models its schema well, so
Alembic can generate and verify migrations. Migrations must be written the same way by every
contributor, checked in CI and applied automatically in compose and Kubernetes, where pods of the
old version keep serving while a release rolls out.

## Decision
1. **Alembic, scripts inside the package.** `src/tandemetry/storage/postgres_migrations/` ships in
   the image; `tandemetry migrate` applies them after ClickHouse over one connection, DDL and
   `alembic_version` in one transaction. The `alembic` CLI and `alembic.ini` exist for development
   only and read the same `TANDEMETRY_POSTGRES__*` settings; the ini holds no address or password.
2. **Generated, then reviewed.** `alembic revision --autogenerate -m "…"` compares the query schema
   (`postgres_schema.py`) with a migrated database and writes `NNNN_slug.py`: the next four-digit
   id, typed, linted by ruff, without Alembic's marker comments; an id given with `--rev-id` is
   kept when it is already four digits. From the CLI, an autogenerate with no changes writes
   nothing. The author reviews and edits the file; autogenerate misses renames, data
   moves and server defaults.
3. **One schema, one naming convention.** Primary, unique, index and foreign key names follow
   PostgreSQL's own defaults (`<table>_pkey`, `<table>_<columns>_key`, …), so generated names are
   stable and match objects created before the convention; check constraints need an explicit
   name.
4. **CI guards.** Every revision upgrades, downgrades to base and upgrades again; the chain has
   one head with consecutive ids, so two branches that both add `0002` fail before merging; the
   migrated database matches the query schema.
5. **Forward-only in production.** `downgrade` exists for development and tests. A bad migration
   is fixed by the next revision, never by downgrading a production database.
6. **Serialized and bounded.** Each migration transaction first takes a PostgreSQL advisory lock,
   so a second `migrate` (a retried Job, a manual run) waits and then finds nothing to apply. It
   then sets `lock_timeout` (`TANDEMETRY_POSTGRES__MIGRATION_LOCK_TIMEOUT_S`, 5 s): DDL that cannot
   get its table lock in time fails and is retried later, instead of queueing every query behind
   it while a long transaction holds the table.
7. **Expand/contract.** Migrations run before new pods start (the compose `migrate` service, a
   Helm pre-install/pre-upgrade Job with #74), so each revision must work with the previous
   application version: add nullable or defaulted columns and new tables first, switch the code in
   a later release, drop the old shape after that. A rename takes three releases.

## Consequences
- + New tables and columns come from the model in one command, in the house style.
- + Conflicting revisions and schema drift fail in CI, not in a deployment.
- + Rolling releases never meet a schema their running pods cannot use.
- − `revision`, `history` and `current` need a reachable database (the compose PostgreSQL), since
  `env.py` numbers every revision; generating one needs it migrated to head.
- − A chain is kept linear: `alembic merge` would write an unnumbered revision, which CI refuses;
  a branch that collides renumbers its revision instead.
- − Breaking changes take several releases.

## Rejected
- Hand-written SQL files as for ClickHouse: no generation, no drift check, and PostgreSQL's
  transactional DDL would go unused.
- Random hex revision ids: unreadable history and no visible order.
- Migrating at service startup: replicas race and a failed migration takes the service down.
- Downgrades as the rollback path: they lose data written since the upgrade.
