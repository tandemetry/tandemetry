# ADR-018: Several `serve` replicas share their API rate limits in Redis, and limit alone without it

- Status: Accepted
- Date: 2026-12-22

## Context
The API rate limits (ADR-011) live in each `serve` process, so N replicas allow N times the quota.
ADR-011 already chose the way out: the same port and the same GCRA in one Lua script on Redis. It also
says that the limiter fails open when Redis is unreachable. That would remove the limit exactly while
the system is in trouble, although every replica can still count in its own memory. Issue #82 also asks
for an explicit choice between answering and refusing during an outage.

## Decision
Redis is optional. Without `TANDEMETRY_REDIS__HOST` the limits stay in memory, as before. With it:

1. **One script call decides.** It reads, computes and writes one timestamp per key, so concurrent
   replicas cannot both spend the last request. Time comes from Redis `TIME`, one clock for all
   replicas, in whole microseconds: Lua numbers are doubles and cannot hold epoch nanoseconds exactly.
   Intervals are whole microseconds in both limiters, rounded down, so a client at the advertised rate is never refused. A
   stored time further ahead than one window is cut to it, so a clock step or a failover cannot lock a key out.
2. **Keys** are `<prefix>:ratelimit:<tier>:<client address or key id>` and expire when the quota is full
   again. Addresses are not hashed: a plain hash of an IPv4 address is easy to reverse, and they
   live for seconds.
3. **An outage means limits per replica, not no limits.** This replaces "fails open" in ADR-011. The
   default, `local`, uses the in-memory limiter; `closed` answers `503` with `Retry-After`. A call is given up after
   0.25 s, and after a failure Redis is left alone for 5 s, then one request tries it. A counter and the
   alert `TandemetryRateLimitStoreFailing` report it.
4. **Start.** With Redis unreachable `serve` starts and warns, because it also receives webhooks. A wrong
   password, missing permission or untrusted certificate stops it: that is a mistake in the
   configuration, and it would otherwise stay unnoticed.
5. **Least privilege** (ADR-014). `serve` connects as its own Redis user, limited to the script's commands
   and its key prefix, over verified TLS by default in the chart, through its own NetworkPolicy peer.
6. **The chart asks.** `serve.replicas` above 1 fails the render until `redis.enabled` is `true` or
   `false`; `false` accepts limits per replica.

## Consequences
- + The advertised quota holds for any number of `serve` replicas.
- + A Redis outage never takes the API down by default and is never worse than having no Redis.
- − One more store to run once `serve` is replicated. It holds nothing worth a backup.
- − Every API request waits for one or two Redis round trips; a slow reply moves that replica to its own
  limits for 5 s.
- − During an outage N replicas allow up to N times the quota, and starting or ending one gives keys a
  fresh quota.
- − A Redis failover can lose the last writes, which gives back at most about one burst.
- − One endpoint only: the client does not follow Redis Cluster redirects or ask Sentinel.
- − An upgrade with several replicas and no choice about Redis fails until the value is set.
- Rejected: failing open — floods and key guessing would be unlimited during an outage.
- Rejected: `INCR` with an expiry — a fixed window, already rejected in ADR-011.
- Rejected: `WATCH` and `MULTI` — retries under exactly the contention the limit is for.
- Rejected: the clock of each replica — clocks differ between hosts, and monotonic clocks cannot be compared.
- Rejected: Redis in the compose stack — it runs one `serve`.
