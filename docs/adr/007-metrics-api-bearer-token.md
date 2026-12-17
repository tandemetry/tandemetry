# ADR-007: Metrics API on the webhook listener, behind a bearer token

- Status: Accepted; authentication superseded by [ADR-008](008-api-keys.md)
- Date: 2026-12-11

## Context
The Slack report and other consumers need the weekly metrics over HTTP with a typed, versioned
contract instead of the ClickHouse schema. `tandemetry serve` already runs the only HTTP listener,
and it must be reachable by GitHub, so whatever it serves is public (a tunnel locally, an ingress
later). Metrics are aggregates without per-developer data, but they are still the customer's data.
Grafana reads ClickHouse directly and does not need this API.

## Decision
Serve the read-only Metrics API (`/api/v1/...`) from the `serve` listener and require
`Authorization: Bearer <TANDEMETRY_API__METRICS_TOKEN>` on every metrics route, the OpenAPI
document included, compared in constant time. Without a token the routes are not mounted (404)
and `serve` does not open ClickHouse; a token shorter than 32 characters stops `serve`. With a
token, `serve` connects to ClickHouse at startup and fails fast when it cannot.

## Consequences
- + One process, one port, one Helm Service; webhook-only deployments need no ClickHouse.
- + No public route reveals the API: without the token every metrics path, the schema included, answers 401.
- − One shared token: no per-consumer revocation or scopes; rotating it means restarting `serve`.
- − With a token set, a ClickHouse outage at startup also stops webhook intake; Kafka-only
  operation needs the token unset.
- Rejected: a separate, non-public listener — a second server or command, port and Service for the
  same isolation a token gives behind TLS; Swagger UI — loads assets from a CDN (hard rule 3).
