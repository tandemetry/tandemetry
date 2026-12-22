# ADR-016: Event retention is a ClickHouse TTL set by `migrate`, off by default

- Status: Accepted
- Date: 2026-12-22

## Context
The `events` table holds personal data: logins, commit author emails, commit messages and pull request
texts. Teams that answer to GDPR, SOC 2 or ISO 27001 must be able to limit how long they keep it.
Metrics are views computed from `events` at read time (ADR-005), so deleting events also deletes
the metric history built on them, and nothing can restore it except a backfill. A pull request
needs its commits, its opening, its merge and the 14 days after it to be counted correctly.

## Decision
Add one setting, `TANDEMETRY_RETENTION__EVENTS_DAYS`. The default, 0, keeps events forever; any other
value must be between 90 and 3650, so that a typo cannot empty the reports. The upper bound matters
as much as the lower: ClickHouse's `DateTime` ends in 2106 and wraps, so "100 years" would expire
every event at once. `tandemetry migrate` applies it,
like the other deployment configuration (ADR-006): it compares the table's TTL with the setting and
changes it only when they differ, because a change rewrites the table. The TTL is on
`occurred_at`, so a backfill cannot bring expired events back. The `migrate` user gets
`ALTER TTL` on `events` only.

## Consequences
- + One setting bounds how long names, emails and commit messages stay in ClickHouse; ClickHouse does
  the deletion, with no job to run or monitor.
- + Upgrading changes nothing for an existing installation until the setting is used; only then does
  it need the new grant. The exception is a TTL set by hand, see below.
- − The oldest weeks of every report shrink as their pull requests expire; the README says to keep
  events longer than the longest reported period.
- − Commits are dated by their committer, often days before the pull request opens, so they expire
  first. In its last days in the reports a pull request can lose its failed checks or a revert, and
  one that gets a new event then can lose an agent label that came from a commit trailer. Weeks
  well inside the limit are not affected.
- − The setting is the source of truth: a TTL set by hand is replaced, and a `migrate` without the
  setting removes it (and fails without the new grant). That direction keeps data, and `migrate`
  prints what it applied. `helm rollback` does not run `migrate`, so it leaves the limit in place.
- − Expired events go when ClickHouse merges data, not at an exact time. Kafka topics and backups
  have their own retention, which the operator sets.
- Rejected: a default limit — an upgrade would silently delete history.
- Rejected: storing metrics in their own tables so they outlive the events — reverses ADR-005; worth
  a new ADR if teams need short retention with long reports.
- Rejected: a scheduled `DELETE` — needs a scheduler and a user that may delete any event.
