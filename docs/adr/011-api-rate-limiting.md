# ADR-011: API rate limiting with GCRA in two tiers

- Status: Accepted
- Date: 2026-12-17

## Context
The Metrics API (ADR-007) answers anyone who can reach `serve`. Without a limit, one client can
exhaust ClickHouse with metric queries or try tokens as fast as the network allows. Issue #62 asks
for a per-key limit with `429` and `Retry-After`, in memory for one replica and optionally in
Redis. Today there is one shared metrics token; per-consumer API keys arrive with #61 (ADR-008).
The limit must stay correct under clock changes and floods of distinct addresses, cost no I/O on
the default path, and keep the same behaviour when a shared store replaces process memory.

## Decision
1. **Algorithm: GCRA (Generic Cell Rate Algorithm).** It is a token bucket expressed as one
   timestamp per key, the theoretical arrival time of the next request. A quota is a sustained
   rate per minute and a burst. A request passes when it is no earlier than `burst` intervals
   before that time; a refused request changes nothing. `Retry-After` and the reset time follow
   exactly from the stored timestamp. Time is counted in whole nanoseconds of a monotonic clock:
   wall-clock steps neither open nor close the limit, and no float rounding drops the last request
   of a burst at rates that do not divide a minute evenly. The burst covers at least one second of
   the fastest tier, so the advertised window is never shorter than a second.
2. **Two tiers on `/api/v1/*`.** First per client address, before the token is checked: it bounds
   floods and token guessing. Then per authenticated key (`metrics-token` today, the key id after
   #61): the quota belongs to the consumer, from whichever address it calls. IPv6 clients are
   keyed by their /64, since one client usually holds a whole /64; IPv4-mapped IPv6 counts as
   IPv4; a request without a usable address shares the key `unknown` instead of passing unlimited.
3. **Webhooks are not limited.** GitHub does not redeliver a refused webhook, so a `429` would lose
   events; the HMAC signature already rejects strangers.
4. **One port, `RateLimiter`, async.** `InMemoryRateLimiter` keeps an LRU-ordered map of timestamps,
   drops keys whose quota is full again and evicts the least recently used key past
   `max_tracked_keys`, so a flood of addresses cannot grow memory without bound. A Redis adapter
   (#82) implements the same port with the same GCRA in one Lua script, which keeps the decision
   atomic across replicas; it fails open (and counts the failure) when Redis is unreachable,
   because the limit protects capacity and must not take the API down with it. *Replaced by
   [ADR-018](018-shared-rate-limit-state.md): without Redis each replica limits in its own memory.*
5. **Standard headers.** Every successful answer carries `RateLimit-Policy` and `RateLimit` per tier
   (IETF draft `draft-ietf-httpapi-ratelimit-headers`): quota `q` = burst over window `w` = the
   seconds an empty quota takes to refill, remaining `r` and reset `t`. A `429` carries
   `Retry-After` in whole seconds, rounded up and at least 1.
6. **Observable.** `tandemetry_http_rate_limited_total{route,tier}` counts refusals, the audit log
   records them as status `429`, and the alert `TandemetryRateLimitSpike` fires on a sustained
   spike. A tier set to 0 per minute is off, and `serve` says so at start.
7. **Client addresses behind a proxy** come from `X-Forwarded-For` only when
   `TANDEMETRY_API__TRUSTED_PROXIES` names the proxies; `*` is refused at start, since any client
   could then choose its own address and a fresh quota. Without it every client behind the proxy
   shares one quota.

## Consequences
- + Brute force and floods are bounded before authentication, per-consumer fairness after it.
- + O(1) memory per active key and an explicit bound on keys; no I/O on the default path.
- + Clients can pace themselves from the headers instead of discovering the limit by `429`.
- + Moving to Redis changes the wiring, not the routes or the algorithm.
- − In memory, each replica limits on its own: with N replicas the effective limit is N times the
  quota unless they share it in Redis ([ADR-018](018-shared-rate-limit-state.md)).
- − Evicting a key under a flood of addresses resets that key's quota; the bound on memory is
  worth more than the precision for keys that are not calling.

## Rejected
- Fixed windows: twice the quota passes across a window boundary.
- Sliding logs: memory grows with the request rate per key.
- Limiting by token only: unauthenticated requests would be unlimited, which is where guessing
  happens.
- Limiting webhooks: lost deliveries for no security gain over the signature.
- `slowapi` and similar libraries: global limiter state, wall-clock windows, no per-tier headers.
