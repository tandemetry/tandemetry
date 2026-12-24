# ADR-020: API key changes are recorded in an append-only PostgreSQL table

- Status: Accepted
- Date: 2026-12-24

## Context
`tandemetry api-keys create` and `revoke` leave the times on the key's row (ADR-008) but not who acted.
A SOC 2 audit (CC6.2) asks who granted and removed access. The `tandemetry.audit` log on stderr is not
enough: output of a command run through `kubectl exec` goes to the caller's terminal, not to the pod's
log. The CLI cannot tell who runs it either, because in a container the OS and database users are shared.

## Decision
1. **A row per change.** `api_key_audit` holds the time, action, outcome, key id, name, scopes, expiry,
   actor, reason and database user. Revoking an unknown or already revoked key is recorded too.
2. **Same transaction.** The change and its record are committed together or not at all.
3. **The actor is declared.** `--actor` is required and `--reason` optional; neither is verified. The
   database user is filled in by PostgreSQL.
4. **Append-only.** A trigger refuses `UPDATE`, `DELETE` and `TRUNCATE`. The table belongs to
   `tandemetry_migrate` (ADR-014), so `serve` cannot remove the trigger.
5. **Never the secret.** `revoke` takes only a well-formed id, so a whole key pasted by mistake is refused
   before it is stored, and the error does not repeat it. `--name`, `--actor` and `--reason` refuse text
   that holds a whole key.
6. `tandemetry api-keys history` prints the table.

## Consequences
- + Who granted and removed access, and why, can be read from one place without a log platform.
- − The actor can be false. Kubernetes audit logs of `kubectl exec` show the authenticated person.
- − A compromised `serve` can still change `api_keys` directly or add false records; it cannot change or
  remove existing ones. `tandemetry_migrate` owns the table and can.
- − Records are kept forever and can name a person. Erasing one means disabling the trigger as the owner.
- − Keys created before this version have no creation record.
- − Scripts that call `create` or `revoke` must add `--actor`.
- Rejected: a record on stderr as well — two sources to reconcile, and the log misses `kubectl exec`.
- Rejected: taking the actor from the OS user — in a container it is the same for everyone.
- Rejected: a trigger on `api_keys` that writes the record — it would catch direct SQL but could not name
  the actor or see a revocation of an unknown key.
