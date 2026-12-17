# ADR-010: Observability with Prometheus metrics and OpenTelemetry traces

- Status: Accepted
- Date: 2026-12-15

## Context
`serve`, `normalize`, `consume` and `attribute` only log. Operators need throughput, errors,
GitHub rate-limit waits and lag, and a delivery should be traceable from the webhook to
ClickHouse. The architecture names Prometheus, Grafana and OpenTelemetry. Two constraints shape
the design. No call may leave the customer's infrastructure unless it is explicitly configured
(hard rule 3), and the code has no hidden globals: collaborators come through constructors. The
usual setup of both libraries rests on process-wide globals (`prometheus_client.REGISTRY`, OTel's
global tracer provider and propagator).

## Decision
1. **Metrics use `prometheus_client` directly, traces use OpenTelemetry.** The OTel Prometheus
   exporter registers on the global registry and cannot be given another one; the OTel metrics
   SDK adds a layer without a benefit here.
2. **One private `CollectorRegistry` per process**, built where the CLI wires the commands and
   passed through constructors. Domain code depends on narrow ports (`BatchMetrics`, later the
   HTTP, GitHub and publish ports); one adapter, `PrometheusMetrics`, implements them. The
   process collector (CPU, memory, open files; Linux only, it reads `/proc`) is registered on the
   private registry.
3. **Metrics are served on a separate ops listener**, never on the public `serve` listener that
   GitHub reaches (ADR-007). Each long-running command (`serve`, `normalize`, `consume`,
   `attribute`) opens it with `prometheus_client.start_http_server` in a daemon thread, so
   scrapes never block the event loop while the command runs. It is off unless `TANDEMETRY_OBSERVABILITY__METRICS_PORT` is set
   and binds `127.0.0.1` by default; containers set `0.0.0.0` on the internal network only.
   One-shot commands (`migrate`, `backfill`, `publish-sample`) expose nothing: a pull model
   cannot scrape them reliably.
4. **Disabled exporters cost nothing.** Without a metrics port there is no socket and no thread;
   instruments still count in memory. Without an OTLP endpoint the tracer is a no-op and no
   tracing SDK is built. Traces are exported over OTLP/HTTP only to an endpoint the operator
   configures.
5. **Labels never identify people or unbounded values** (hard rule 2, cardinality): no user,
   login, repository, delivery id or URL. HTTP routes are labelled by their template, unmatched
   paths as `unmatched`; GitHub calls by status; lag by topic and partition.
6. **Traces are manual spans through an injected OTel `Tracer`**, without a global tracer
   provider and without auto-instrumentation. The W3C `traceparent` travels in Kafka record
   headers, never in the event body, so deduplication by `event_id` is unchanged. Record-level
   consumers continue the producer's trace; batch consumers (`consume`, `attribute`) start one
   span per batch with links to each record's context. No OTel Collector ships by default;
   operators can put one in front of their backend by configuration. Local compose ships
   Grafana Tempo (single binary, local storage, retention `TEMPO_RETENTION`) as the trace store;
   any OTLP/HTTP backend works in production.
7. **Consumer lag for scaling comes from the broker.** KEDA's Kafka scaler compares committed
   group offsets with log-end offsets itself, so scaling does not depend on scrapes. The
   services export their processing lag (high watermark minus position per assigned partition)
   for dashboards only.

## Consequences
- + Every service is observable without code changes per deployment: set a port, scrape it.
- + Tests build their own registry and tracer and assert on them; nothing leaks between tests.
- + Nothing leaves the host until an operator configures a scrape or an OTLP endpoint.
- − Each long-running process holds one more port, and two processes on one host need different
  ports.
- − The library defaults (global process metrics, auto-instrumented HTTP spans) are given up and
  re-added explicitly where they matter.
- − Counters reset when a process restarts; Prometheus `rate()` handles that.

## Rejected
- `/metrics` on the public listener: it would publish operational data to anyone who can reach
  the webhook URL.
- OTel metrics SDK with the Prometheus exporter: global registry, a second metrics model.
- FastAPI, aiokafka and httpx auto-instrumentation: global state and noisy spans per ASGI
  message.
- Exporting lag for KEDA: scaling would then fail whenever scraping fails.
- An OTel Collector in the default stack: one more service to run for an optional feature.
