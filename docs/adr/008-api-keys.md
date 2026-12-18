# ADR-008: Per-consumer API keys in PostgreSQL

- Status: Accepted
- Date: 2026-12-17
- Supersedes: the authentication part of [ADR-007](007-metrics-api-bearer-token.md)

## Context
The Metrics API accepts one shared bearer token (ADR-007). Every consumer holds the same secret,
none can be revoked alone, nothing expires, and rotating it restarts `serve`. The audit log and the
rate limiter (ADR-011) see one principal, `metrics-token`, for every caller. SOC 2 CC6.1–CC6.3
expects access to be granted per consumer, limited in scope and removable. PostgreSQL is already
in the stack for configuration state and has no tables yet. Webhook deliveries can also be
replayed: a valid signed body sent again is accepted again (#61).

## Decision
1. **Keys belong to consumers.** A key is `tdm_<id>_<secret>`: an 8-character lowercase id and a
   32-character secret from `secrets` (about 190 bits). `tandemetry api-keys create --name …`
   prints it once; `list` shows id, name, scopes, times and status; `revoke <id>` marks it.
2. **Only a digest is stored.** The `api_keys` table in PostgreSQL holds the id, name, scopes,
   `created_at`, `expires_at`, `revoked_at`, `last_used_at` and the SHA-256 of the secret. A fast
   hash is enough for random secrets of this length; slow password hashes (bcrypt, argon2) exist
   for guessable human passwords and would cost every request. Lookup is by id, the digest is
   compared in constant time. Revocation keeps the row for the audit trail.
3. **Every key expires** (90 days unless `--expires-in-days` says otherwise) and carries scopes;
   `metrics:read` is the only one so far. A missing scope answers `403`, an unknown, expired,
   revoked or malformed key `401`, so the auth-failure alert covers both.
4. **Checked on every request, without a cache.** A revoked key stops working at once; Metrics API
   traffic is low. `last_used_at` is written at most once a minute per key, so reads do not turn
   into writes.
5. **The key id is the principal** in the audit log, the rate limiter and traces; the secret
   never appears anywhere but in the `create` output.
6. **`TANDEMETRY_API__METRICS_TOKEN` is removed** with the switch to keys. There is no external
   installation on v0.x to keep compatible; the README describes moving a consumer to a key.
7. **Migrations with Alembic.** `tandemetry migrate` applies ClickHouse and PostgreSQL migrations;
   the Alembic scripts ship inside the package, so the image migrates without the repository.
   How revisions are written, checked and rolled out: [ADR-012](012-postgres-migrations.md).
8. **Webhook replays.** `serve` records the SHA-256 of each signed delivery body in PostgreSQL. A
   body seen within 24 hours answers `202` without publishing to Kafka and is marked in the audit log:
   GitHub's own "Redeliver" resends the same body and must not fail, and consumers already deduplicate
   events, so a replay only costs capacity. Old digests are purged. When PostgreSQL is unreachable
   the delivery is accepted and published: losing an event is worse than a replay. A failed publish
   releases the claim; if `serve` dies between claim and Kafka ack, a Redeliver within the window
   is taken for a replay and `tandemetry backfill` recovers the events.

## Consequences
- + Per-consumer grant, scope, expiry and revocation without restarting `serve`.
- + The audit log and rate limits name the consumer, not a shared secret.
- + A leaked database dump reveals no usable key.
- − `serve` needs PostgreSQL: an outage there refuses Metrics API reads and lets replays through.
- − One extra indexed read per Metrics API request.
- Future: a UI would authenticate people with OIDC/SSO; API keys stay for machines.

## Rejected
- Keep the shared token next to keys: two code paths for one job on a project with no installs.
- Store keys in a settings file: revocation would still need a restart, and the file holds secrets.
- bcrypt or argon2 for the secret: built for low-entropy passwords; adds latency per request.
- Cache keys in `serve`: revocation would lag behind by the cache lifetime.
- `409` for a replayed delivery: breaks GitHub's Redeliver and adds nothing over deduplication.
- `X-GitHub-Delivery` as the replay key (amended 2026-12-18, before release): the signature
  covers only the body, so a captured delivery resent under a new id would pass. The body digest
  cannot change without the secret, and Redeliver sends the same body.
