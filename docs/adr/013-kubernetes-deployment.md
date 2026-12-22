# ADR-013: Kubernetes deployment: application-only Helm chart, KEDA on broker lag

- Status: Accepted
- Date: 2026-12-18

## Context
Kubernetes, Helm and KEDA are accepted deployment choices (CLAUDE.md rule 6), but the stack runs
only in docker compose. A production install already has Kafka, ClickHouse and PostgreSQL run by
someone else (a managed database, MSK or Strimzi, ClickHouse Cloud or Altinity), and their secrets
already live in Kubernetes Secrets. Clients refuse to auto-create Kafka topics (#91), migrations
must run before new code (ADR-004, ADR-012), and the CLI stops cleanly only on SIGINT while
Kubernetes sends SIGTERM. `normalize`, `consume` and `attribute` serve no HTTP API, only the ops
metrics listener (ADR-010), and the API rate limits live in each `serve` process (ADR-011).

## Decision
Ship one Helm chart, `deploy/helm/tandemetry`, that installs only Tandemetry and expects Kafka,
ClickHouse and PostgreSQL to exist. Values name their hosts and reference existing Secrets for
passwords and GitHub App credentials; no secret value is ever a chart value, and each workload
receives only the secrets it uses (`serve`: webhook secret, ClickHouse and PostgreSQL passwords;
`normalize`: App client id and key; `consume` and `attribute`: ClickHouse password; `migrate`:
both database passwords). Two pre-install/pre-upgrade hook Jobs run first: `kafka-topics` (weight
−10, the same commands as compose's `kafka-init`, off with `kafka.topics.create=false`) and then
`migrate` (weight 0), so schema changes land before the Deployments are updated. `serve`,
`normalize`, `consume` and `attribute` are Deployments; `serve` is probed on `/healthz`, the
workers on `/metrics` of the ops port, and every container has CPU and memory requests and
limits. The image declares `STOPSIGNAL SIGINT`. `serve` keeps a fixed replica count. With
`keda.enabled`, a KEDA `ScaledObject` per consumer scales `normalize`, `consume` and `attribute`
on the lag of their own consumer group and topic, read from the broker by KEDA's `kafka` scaler:
one replica per `lagThreshold` records behind (50 for `normalize`, which calls the GitHub API;
500 for the others), from `workers.<name>.replicas` (1) up to the topic's partition count, since
an extra consumer would get no partition (`allowIdleConsumers: false`), with a 300 s scale-down
window so short dips do not churn pods. The Deployments then omit `replicas`, so `helm upgrade`
leaves the autoscaler's count alone. For local use,
`deploy/k3d/` holds single-replica dev manifests for the infrastructure, with the compose images.

## Consequences
- + The chart fits clusters where the data stores are run by a platform team or a cloud provider.
- + Secrets stay in the cluster's own store; least privilege per workload is checked by tests.
- + Topics and migrations are in place before any new pod starts, in the order the code expects.
- − Worker probes hit a listener thread: a hung event loop still looks alive. A loop-driven
  heartbeat is a follow-up.
- + Consumers follow the backlog without an extra metrics pipeline: KEDA asks the broker, so
  scaling works even when Prometheus is down.
- − `serve` does not scale on load by itself; replicas can share the rate limits in Redis
  ([ADR-018](018-shared-rate-limit-state.md)).
- − KEDA's `kafka` scaler speaks an older protocol version (`keda.kafkaVersion`, 3.9.0, verified
  against Kafka 4.4); a broker upgrade that drops it needs that value raised.
- − KEDA runs in its own namespace, so `kafka.bootstrapServers` must resolve from there: use the
  full `*.svc.cluster.local` name.
- − The k3d recipe needs about 6 GB for k3s, Kafka, ClickHouse and PostgreSQL.
- Rejected: Bitnami sub-charts for the data stores — the image catalog went paid, and they would
  not be how production runs them.
- Rejected: operators (Strimzi, CloudNativePG, Altinity) in the recipe — three CRD stacks to run a
  laptop demo; named in the README as the production path.
- Rejected: broker topic auto-creation or a `tandemetry topics` command — the first is refused by
  design, the second duplicates the Kafka CLI.
- Rejected: an HPA for `serve` — per-process rate limits multiply with replicas (ADR-011).
- Rejected: scaling on the lag the workers export to Prometheus — adds the Prometheus adapter and
  a scrape delay; the broker already knows the lag.
- Rejected: `minReplicaCount: 0` — the first event after idle would wait for a pod to start.
