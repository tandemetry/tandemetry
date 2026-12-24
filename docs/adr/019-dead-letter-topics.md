# ADR-019: Records that fail on their own go to a dead-letter topic; every other failure stops the worker

- Status: Accepted
- Date: 2026-12-24

## Context
A consumer commits a batch only when every record in it is done, so one record that can never succeed
blocks its partition. Today known failures of a single record are logged by position and skipped, which
keeps the partition moving but leaves the record only in the source topic, until the broker's retention
removes it. Skipping on any error would be worse: a revoked App or a wrong key fails on every record,
and the whole stream would be dropped. Kafka has no dead-letter queue of its own for consumer groups
like ours, so the rule, the topics and the way back are ours to define (#106).

## Decision
1. **An explicit list decides.** A record is dead-lettered only when it is not a valid raw webhook or
   event, its delivery lacks the data its event needs, or GitHub answers 404, 410 or 422 for it.
   Everything else, including 401, 403, an unexpected answer, a store failure and any unknown
   exception, stops the worker without committing.
2. **Publish, then commit.** The record goes to the dead-letter topic, acknowledged by all in-sync
   replicas, after the rest of its batch is stored and before the batch is committed. So an outage that
   keeps restarting a worker adds no copies. If that publish fails, the worker stops. A crash between
   the two can store a record twice, which replay tolerates because events are deduplicated by `event_id`.
3. **One topic per source topic**: `raw.github.dlq` and `events.normalized.dlq`, one partition each, kept
   30 days by default. Their size limit is 64 KiB above the source's, so the largest record still fits with
   its added headers.
4. **The record is kept as it was**: key, value and headers. Added headers name the reason, the error
   (field names and error types, or the GitHub request path and status; never the record's text), the
   consumer group, the source topic, partition and offset, and the time.
5. **Replay is a command run by a person.** `tandemetry replay-dead-letters raw|events` copies records
   back to the source topic, without the added headers, up to the end of the topic as it was at the start.
   It commits its own offsets, so each run takes only new dead letters. A record that fails again returns to the dead-letter topic and waits for the next run.
6. **Least privilege** (ADR-014). Workers may only write to the dead-letter topics. Replay has its own Kafka
   user, and in the chart it is a suspended CronJob that a person starts as a Job.

## Consequences
- + One bad record no longer blocks a partition, and it can be recovered after a fix.
- + A wrong App that gets 404 for every installation was skipped silently; now its records can be replayed.
- + Lag falls as before, because dead-lettered records are committed; KEDA (ADR-013) needs no change.
- − A record-specific failure outside the list, for example a 403 for one installation,
  still blocks its partition until the list grows. This is deliberate: a stopped worker is visible and loses nothing.
- − A batch that ClickHouse always rejects still stops the consumer: from the client it looks like an outage.
- − `raw.github.dlq` keeps whole webhook bodies for 30 days, usually longer than `raw.github` does.
- − `consume` and `attribute` both read `events.normalized`, so an invalid event is dead-lettered twice.
  Replay publishes one copy per source position, or every failed replay would double them.
- − The broker forgets the offsets of an idle consumer group (7 days by default), so a later replay can
  repeat records that were already moved. It costs work, not correctness.
- Rejected: dead-letter on any error — an outage or a wrong credential would empty the source topic.
- Rejected: stop after N failures in a row — a quiet stream never reaches N, and a burst of bad records does.
- Rejected: one shared dead-letter topic — ACLs and replay would need to sort records by origin.
- Rejected: a table in PostgreSQL — `normalize` and `consume` would need one more store to make progress.
- Rejected: automatic replay — without a fix the same records would circle forever.
