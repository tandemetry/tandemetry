# Security

What Tandemetry protects, how, and what it leaves to the team that runs it. Report a vulnerability as
described in [SECURITY.md](../SECURITY.md).

"By default" below means the Helm chart with its default values. The compose stack and the k3d recipe
are for trials on one machine. Compose publishes its ports on `127.0.0.1` only and uses plaintext to
every store; k3d uses plaintext to Kafka and ClickHouse and unverified TLS to PostgreSQL.

The chart connects as one user per workload but does not create the users. The store grants and query
limits below hold once an admin has created them as in
[Database users in production](../deploy/README.md#database-users-in-production); compose and k3d do
it for you. The limited Grafana user comes with compose only; elsewhere create it from
[grafana.xml](../deploy/clickhouse/users.d/grafana.xml).

## Trust boundaries

```mermaid
flowchart LR
  GH[GitHub] -- "1: signed webhooks" --> SV
  CL[API client] -- "2: API key" --> SV
  subgraph cluster [Operator's infrastructure]
    subgraph release [Tandemetry release, default-deny network]
      SV[serve]
      NZ[normalize]
      WK[consume, attribute]
      SR[slack-report]
    end
    subgraph stores [Stores the operator runs]
      K[(Kafka)]
      CH[(ClickHouse)]
      PG[(PostgreSQL)]
      RD[(Redis, optional)]
    end
    GF[Grafana]
  end
  SV -- "3" --> K
  SV -- "3" --> CH
  SV -- "3" --> PG
  SV -- "3" --> RD
  NZ -- "3" --> K
  WK -- "3" --> K
  WK -- "3" --> CH
  GF -- "3: read-only user" --> CH
  NZ -- "4: read-only App token" --> GH
  SR -- "2: API key" --> SV
  SR -- "6: weekly totals, if enabled" --> SL[Slack]
```

| # | Boundary | What crosses it | Guard |
| --- | --- | --- | --- |
| 1 | Internet → `serve`, `/webhooks/github` | webhook bodies | HMAC signature, size limit, replay check |
| 2 | Network → `serve`, `/api/v1` | metric queries | API key, scope, rate limits |
| 3 | Workload → store | events, attributions, key digests, client addresses (Redis) | TLS, one store user per workload, NetworkPolicy |
| 4 | `normalize` → GitHub | API reads | HTTPS, short-lived installation token, read-only permissions |
| 5 | Prometheus → `/metrics` of each workload | counters, no personal data | NetworkPolicy only; no authentication or TLS |
| 6 | `slack-report` → Slack, off by default | weekly totals per cohort and agent; no people, no repositories | HTTPS, a secret webhook URL, no redirects, its own NetworkPolicy |

TLS from outside ends at the operator's edge; the edge exposes only the two paths above
([ADR-014](adr/014-hardened-runtime.md)). Tandemetry sends nothing to its authors. The outbound
connections are the GitHub API and, if configured, an OTLP endpoint and a Slack webhook.

## Threat model

[STRIDE](https://learn.microsoft.com/en-us/azure/security/develop/threat-modeling-tool-threats) per
component. "Operator" marks what the product cannot do for you.

### Webhook endpoint

| Threat | Mitigation |
| --- | --- |
| **Spoofing:** a stranger posts events | HMAC-SHA256 over the raw body, compared in constant time; `serve` does not start with an empty secret ([signature.py](../src/tandemetry/ingest/github/signature.py)) |
| **Tampering:** a delivery is changed or sent again | The signature covers the body; the same body within 24 hours is not published again ([replay.py](../src/tandemetry/ingest/github/replay.py), [ADR-008](adr/008-api-keys.md)) |
| **Repudiation** | One audit record per request, with `github-webhook` as the principal only after a valid signature ([observability.py](../src/tandemetry/api/observability.py)) |
| **Information disclosure** | Answers have no body; logs name the failing field, never its value ([validation.py](../src/tandemetry/events/validation.py)) |
| **Denial of service** | Bodies over 25 MiB are refused while they are read ([webhooks.py](../src/tandemetry/api/webhooks.py)). Requests are not rate limited ([known limits](#known-limits)) |
| **Elevation of privilege** | `serve` runs without root, capabilities, a writable root filesystem or a Kubernetes API token ([ADR-014](adr/014-hardened-runtime.md)) |

### Kafka

| Threat | Mitigation |
| --- | --- |
| **Spoofing:** another client joins | `SASL_SSL` with a SCRAM user per workload by default |
| **Tampering:** forged or broken records | Consumers validate every record and move invalid ones to a dead-letter topic ([consumer.py](../src/tandemetry/events/consumer.py)). A client allowed to write can still forge a valid event. Operator: [ACLs per user](../deploy/README.md#encrypted-transport-in-production) |
| **Repudiation** | Operator: broker audit logs |
| **Information disclosure** | TLS on the wire. `raw.github` holds whole webhook bodies. Operator: ACLs, disk encryption, topic retention |
| **Denial of service** | Backlogs wait in Kafka and KEDA can scale the workers on lag ([ADR-013](adr/013-kubernetes-deployment.md)). Operator: broker quotas and disk alerts |
| **Elevation of privilege** | Workloads need no admin rights; only the `kafka-topics` Job creates and alters topics, as its own user |

### ClickHouse

| Threat | Mitigation |
| --- | --- |
| **Spoofing** | HTTPS with certificate verification by default; a user per workload ([tandemetry.xml](../deploy/clickhouse/users.d/tandemetry.xml)) |
| **Tampering** | `serve` and Grafana can only read; `consume` can only insert into `events`; `attribute` can insert into `events` and `pull_request_attributions`, `migrate` into every table; only `migrate` can change or drop tables. API parameters are bound, never put into the SQL text ([clickhouse_metrics.py](../src/tandemetry/storage/clickhouse_metrics.py)) |
| **Repudiation** | Each label is stored with the rule that matched. Operator: ClickHouse's `query_log` shows which user ran what |
| **Information disclosure** | `consume` cannot read. `serve`, `attribute`, `migrate` and Grafana can read `events`, personal data included ([known limits](#known-limits)). Operator: disk encryption |
| **Denial of service** | Queries of `serve` and Grafana are capped by limits the client cannot exceed: 60 s, 2 GB, 1 million rows, and a number of queries at once |
| **Elevation of privilege** | No workload is an admin, and the grants are tested against a real server ([test](../tests/deploy/test_clickhouse_roles_integration.py)) |

### PostgreSQL

| Threat | Mitigation |
| --- | --- |
| **Spoofing** | `verify-full` TLS by default; separate `migrate` and `serve` users ([roles.sql](../deploy/postgres/roles.sql)) |
| **Tampering** | `serve` changes rows, never the schema. It can also write `api_keys` ([known limits](#known-limits)) |
| **Repudiation** | A revoked key keeps its row and first revocation time. Each key created and each attempt to revoke a well-formed id is recorded, with the change itself, in `api_key_audit`, which `serve` can add to but not change ([ADR-020](adr/020-api-key-audit.md), [known limits](#known-limits)) |
| **Information disclosure** | Only SHA-256 digests of key secrets and webhook bodies are stored; a stolen dump holds no usable key ([ADR-008](adr/008-api-keys.md)) |
| **Denial of service** | A running `serve` still accepts webhooks without PostgreSQL, without the replay check; one that starts during the outage exits. The Metrics API answers `503`. An alert rule covers the outage ([known limits](#known-limits)); `backfill` recovers missed events |
| **Elevation of privilege** | Neither user is a superuser, and `serve` cannot touch the migration history ([test](../tests/deploy/test_postgres_roles_integration.py)) |

### Redis

Optional: only for sharing the API rate limits between `serve` replicas.

| Threat | Mitigation |
| --- | --- |
| **Spoofing** | TLS with certificate verification by default; `serve` has its own user ([start.sh](../deploy/redis/start.sh)) |
| **Tampering:** resetting or blocking a quota | The user may run only the limiter's commands on its own key prefix ([test](../tests/storage/test_redis_rate_limiter_integration.py)). Whoever holds its password can still change those keys |
| **Repudiation** | Operator: Redis's `ACL LOG` |
| **Information disclosure** | Client addresses for seconds; no credential, only key ids. Operator: keep persistence off |
| **Denial of service** | A slow or missing Redis costs the requests in flight, then one request every 5 s, at most 0.25 s each; meanwhile each replica limits in memory ([ADR-018](adr/018-shared-rate-limit-state.md)). Operator: `maxmemory` with `volatile-ttl`, so a flood of addresses cannot fill it |
| **Elevation of privilege** | No admin commands; of the release's pods only `serve` may connect. Operator: restrict who else can reach Redis |

### Metrics API

| Threat | Mitigation |
| --- | --- |
| **Spoofing:** guessed or stolen keys | About 190 random bits per secret, constant-time comparison, expiry (90 days by default), and revocation that works on the next request ([api_keys.py](../src/tandemetry/auth/api_keys.py)) |
| **Tampering** | Every route is read-only |
| **Repudiation** | The audit record names the key id, route, status and client address, never the key, path or query ([logs.py](../src/tandemetry/observability/logs.py)) |
| **Information disclosure** | Only aggregates by week, repository, cohort and agent, never by developer; in a repository with one contributor the rows still describe that person. Every `/api/v1` route needs a key, the OpenAPI document included; answers are `no-store` ([security.py](../src/tandemetry/api/security.py)) |
| **Denial of service** | Rate limits per client address before the key is checked, and per key after it ([ADR-011](adr/011-api-rate-limiting.md)) |
| **Elevation of privilege** | Keys carry scopes (`metrics:read` is the only one so far), and a missing scope answers `403`. Keys are created only with the CLI, which needs the PostgreSQL password |

### Slack report

Off by default ([ADR-017](adr/017-weekly-slack-report.md)).

| Threat | Mitigation |
| --- | --- |
| **Spoofing:** someone else posts to the channel | The webhook URL is the credential: it comes from a Secret and never appears in logs or errors ([slack_webhook.py](../src/tandemetry/reports/slack_webhook.py)) |
| **Tampering:** an agent name from a custom catalog carries Slack markup | Names are escaped, shortened and kept on one line ([slack.py](../src/tandemetry/reports/slack.py)) |
| **Repudiation** | `serve` audits both metric requests under the report's own API key |
| **Information disclosure** | Only cohort and agent totals are sent, never people or repositories; plain `http` is refused except on the loopback address |
| **Denial of service** | One request per run; a run whose outcome is unknown is not repeated |
| **Elevation of privilege** | The pod has no store credentials and no Kubernetes API token, and reaches only DNS, `serve` and port 443 outside |

### GitHub credentials and the supply chain

- The GitHub App has read-only permissions, and a test keeps its
  [manifest](../deploy/github-app/manifest.json) that way. Only `normalize` and the `backfill`
  command use its private key; installation tokens are kept in memory only.
- The chart takes secrets from existing Kubernetes Secrets, and each workload gets only its own
  ([ADR-013](adr/013-kubernetes-deployment.md)). In compose `serve` and `normalize` read separate files.
- Build inputs are pinned, changes are scanned, and images are signed with provenance and SBOMs
  ([ADR-015](adr/015-supply-chain.md)).

## Known limits

Accepted risks of the current version, and what to do about each:

| Limit | What to do |
| --- | --- |
| Webhooks are not rate limited, because GitHub does not redeliver a refused one. Up to 25 MiB is read before the signature can be checked | Limit connections and request rate for unsigned traffic at the edge, or allow only [GitHub's hook addresses](https://api.github.com/meta) |
| Several `serve` replicas allow up to N times the API quota while Redis is down, and always with `redis.enabled=false` ([ADR-018](adr/018-shared-rate-limit-state.md)) | Load the `TandemetryRateLimitStoreFailing` alert; set `TANDEMETRY_API__RATE_LIMIT__ON_REDIS_FAILURE=closed` to refuse instead; without Redis divide the limits by the replica count |
| Behind a proxy the client address is the proxy's until the proxy is named, so all clients share one address quota and the audit log shows only the proxy | Set `serve.trustedProxies` (`TANDEMETRY_API__TRUSTED_PROXIES`) |
| The replay check is skipped while PostgreSQL is down. A replay then costs capacity only, because events are deduplicated | Load the `TandemetryWebhookLedgerFailing` alert |
| Records that cannot be processed wait in a dead-letter topic, missing from the metrics, and are deleted after 30 days by default ([ADR-019](adr/019-dead-letter-topics.md)) | Load the `TandemetryRecordsRejected` alert; [replay them](../deploy/README.md#dead-letters) after a fix |
| A compromised `serve` could read `events`, forge webhooks, and add, change or delete API keys | Keep the default pod security and network policies. After an incident rotate its store passwords and the webhook secret, and compare `tandemetry api-keys list` with `tandemetry api-keys history`: a key without a creation record was added directly, or before this record existed. Compare status and expiry too. A matching record is no proof, because `serve` can add false ones: if in doubt, replace the keys |
| `normalize` holds the App's private key and may connect to any public IPv4 address on 443, because NetworkPolicy cannot match host names | Narrow `networkPolicy.github` to GitHub's ranges or your egress proxy |
| The Slack report pod may connect to any public IPv4 address on 443, for the same reason | Narrow `networkPolicy.slack` to an egress proxy that listens on 443 and set `HTTPS_PROXY` in `slackReport.env`, or leave the report off |
| A CNI may apply NetworkPolicies to a new pod with a delay: on k3s a pod could still open a denied connection in its first second | Rely on store credentials as well as the network; the Slack report pod has none. Check your CNI's documentation |
| `/metrics` has no authentication | Keep the NetworkPolicies on and name only your scrapers |
| Grafana's ClickHouse user can read single events, not only aggregates | Give any Grafana account, Viewer included, only to people who may see personal data: a Viewer can send its own SQL to the data source |
| The actor of an API key change is what the person typed, and a compromised `serve` can add false records ([ADR-020](adr/020-api-key-audit.md)) | Restrict who can run the CLI, and log access to it (for example Kubernetes audit logs) |
| The chart's alert rules are off by default, and neither setup includes an Alertmanager | Turn on [the rules and the scraping](../deploy/README.md#alerts-on-kubernetes), or load [the file](../deploy/helm/tandemetry/rules/tandemetry.yml) into your own Prometheus, and connect an Alertmanager |
| One maintainer: no second person has to approve a change | Review the changes of a release before upgrading, and [verify the image](releasing.md) |

## Data inventory

Tandemetry stores no source code of its own accord: `normalize` reads diffs from the GitHub API to
compute changed line ranges and does not store them. Commit messages and pull request texts are stored
as written, so whatever people paste there is stored too.

| Where | What | Personal data | Kept |
| --- | --- | --- | --- |
| Kafka `raw.github` | whole webhook bodies | names, logins, emails, free text | the broker's retention (Kafka's default is 7 days, up to about twice that on a quiet topic); Tandemetry sets none |
| Kafka `events.normalized` | normalized events | logins, author emails, free text | as above |
| Kafka `raw.github.dlq`, `events.normalized.dlq` | copies of the records that could not be processed | as in their source topics | 30 days by default, up to about a week more on a quiet topic, longer than the source topics usually keep them; a replay that fails again starts the time anew |
| ClickHouse `events` | normalized events | logins, author emails, free text | forever, or 90 to 3650 days with [`TANDEMETRY_RETENTION__EVENTS_DAYS`](../deploy/README.md#event-retention) ([ADR-016](adr/016-event-retention.md)) |
| ClickHouse `pull_request_attributions` | repository, pull request number, label, agent, matched rule | the owner's login in the name of a personal repository; a login or email if a custom rule matches one | forever, no setting |
| ClickHouse `rework_ignored_paths` | path patterns | none | forever |
| ClickHouse `system.query_log` | text of the queries run | a login or email someone searched for | your ClickHouse configuration |
| PostgreSQL `api_keys` | key id, name, scopes, times, SHA-256 of the secret | only if the name is a person's | forever, revoked keys included |
| PostgreSQL `api_key_audit` | key id, name, scopes, expiry, action, outcome, actor, reason, database user, time | the actor; the reason and the name if they mention a person | forever, no setting |
| PostgreSQL `webhook_deliveries` | SHA-256 of webhook bodies, time | none | 24 hours by default, purged hourly |
| Redis `<prefix>:ratelimit:*`, if enabled | client addresses and API key ids, each with one timestamp | client addresses | until the quota is full again: at most 20 seconds with the default limits |
| Logs (stderr) | application log and audit records | client addresses | your log platform |
| Prometheus | counters, no names | none | 15 days in compose; otherwise your Prometheus |
| Tempo, if tracing is on | timings, topic names, delivery ids | none | 72 hours in compose; otherwise your trace store |
| Slack, if the report is on | weekly totals per cohort and agent | none; in a team of one the totals still describe that person | your Slack workspace's retention |
| Grafana's own database | accounts, sessions | logins, emails | until an admin removes the account |

**Erasing one person's data.** There is no command for it. Kafka expires by retention; in ClickHouse an
admin deletes the matching `events` rows, which also changes the metrics computed from them. Search
the free text too, not only the author fields: other people's commits and pull requests can name the
person. Re-reading Kafka or a later `backfill` brings deleted events back, so wait for Kafka to expire
and repeat the deletion after a backfill. Backups follow your own schedule.

## SOC 2 mapping

SOC 2 certifies an organisation, not software. Tandemetry is not certified; it is built to be
**SOC 2-ready**: to fit into the audit of a team that hosts it. Criteria are from the 2017 Trust
Services Criteria. Those not listed are entirely the operator's.

| Criterion | Tandemetry provides | The operator provides |
| --- | --- | --- |
| CC6.1 Logical access | API keys stored as digests, a store user per workload, secrets by reference | Secret storage, encryption at rest, access to the cluster and stores |
| CC6.2 Granting and removing access | Keys per consumer, with expiry and immediate revocation; an append-only record of who created and revoked them | Approving and reviewing who gets a key; proving who the declared actor is; Grafana accounts |
| CC6.3 Least privilege | Key scopes, minimal store grants, read-only GitHub App | Creating the store users, Kafka ACLs, Kubernetes RBAC, Grafana accounts |
| CC6.6 External threats | Signature check, rate limits, only two exposed paths, default-deny NetworkPolicies | Edge or WAF, a CNI that enforces the policies |
| CC6.7 Data in transit | Verified TLS to every store by default | Certificates, TLS at the edge |
| CC6.8 Unauthorised software | Signed images with provenance and SBOM, read-only root filesystem | Verifying signatures, for example at admission |
| CC7.1 Vulnerabilities | Dependency, image and code scanning on every change; Dependabot; [SECURITY.md](../SECURITY.md) | Upgrading; scanning the stores and the cluster |
| CC7.2 Monitoring | Audit log, metrics, alert rules for stopped or slow workers, skipped records, refused credentials, rate limits and the replay check | Collecting logs, loading the rules, on-call |
| CC7.3–CC7.5 Incidents | Private reporting and published advisories | Incident response and recovery plan |
| CC8.1 Change management | Every change goes through a pull request with required checks; ADRs; versioned migrations | Approving and testing upgrades |
| A1.2, A1.3 Backup and recovery | Kafka buffering, idempotent consumers, backfill from GitHub | Store replication, backups, restore tests |
| C1.1 Confidential information | The [data inventory](#data-inventory); no data sent to third parties, except weekly totals to Slack if you turn the report on | Classifying the data, limiting who reads it |
| C1.2, P4.2, P4.3 Retention and disposal | Configurable event retention | Choosing the limit; retention of Kafka, logs and backups; erasure requests |
