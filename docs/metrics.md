# Metrics

## In process: `pool.stats` and `pool.metrics()`

`pool.stats` is a `Stats` object with totals since the process started (or was forked).
`pool.metrics()` returns a dict with those totals, `reuse_rate`, `false_warm_rate`,
`capacity`, `waiting`, and five values read from the store: `free`, `draining`, `leased`,
`stopping`, `saturation` (leased ÷ capacity). While the store is down, those five are
left out; the call does not raise.

| Counter | Meaning |
| --- | --- |
| `reused` | Borrowed an existing session |
| `created` | Started a new session (a cold start by design) |
| `warm_hits` | Reused and reported warm |
| `false_warm` | Reused but reported cold: the pool lent a session the runtime had reclaimed |
| `saturated` | Borrows that found the pool full |
| `rate_limited` | Borrows that needed a new session but had to wait for the rate limit |
| `rejected` | Borrows refused at once because `max_waiters` were already waiting |
| `waits` | Borrows that had to wait |
| `wait_s_total`, `wait_s_max` | Total and longest wait, in seconds |
| `exhausted` | Waited the full timeout and got nothing |
| `overflow` | Untracked sessions handed out (overflow, or store outage) |
| `stale_leases` | Returns or renewals by a holder whose lease was already taken back |
| `leases_expired` | Holders that kept a session past its lease; the session is stopped |
| `idle_expired` | Sessions that left the pool by idling out |
| `keepalive_pings` | Keeper pings that worked |
| `ping_errors` | Keeper pings that failed; those sessions are stopped, not lent |
| `prewarmed` | Sessions the Keeper started for `min_free` (these cost money) |
| `stopped` | Sessions stopped |
| `stop_errors` | Failed stop attempts; a pooled session is retried |
| `stops_abandoned` | Never confirmed stopped; left to the runtime's idle timeout |
| `store_errors` | Store calls that failed: down, refused, broken |
| `store_busy` | Store calls the store was too busy to take (`StoreBusy`): load, not an outage |
| `housekeeping_errors` | Housekeeping or Keeper passes that raised; they keep running |

`reuse_rate` = reused ÷ (reused + created). `false_warm_rate` = false_warm ÷
(warm_hits + false_warm).

Alarm on `store_errors` for store outages. Busy periods go to `store_busy`, so an alarm on
`store_errors` fires only when the store is really failing.

## Exporting

Both exporters are opt-in, off the borrow path, and never raise into your code once set
up: a failure is logged and the numbers go out next time.

```python
from agentcore_session_pool.telemetry import EmfReporter, instrument_opentelemetry

# CloudWatch embedded metric format: one JSON line per emit, to stdout by default.
# A line that reaches CloudWatch Logs (Lambda, a container logging to CloudWatch)
# becomes metrics. Create one reporter per pool and keep it: it remembers what it
# has sent, and a new one starts from zero and sends everything again.
reporter = EmfReporter(pool)
reporter.start()  # a line every 60 s; a last line at interpreter exit
reporter.stop()  # or stop it yourself: write a last line, end the thread
reporter.emit()  # or write a line when you choose, e.g. at the end of each Lambda call

# OpenTelemetry: pip install "agentcore-session-pool[otel]".
# How often and where to is up to your OpenTelemetry SDK setup.
instrument_opentelemetry(pool)
```

### Names

| Value | CloudWatch (EMF) | OpenTelemetry |
| --- | --- | --- |
| Every counter above except `wait_s_total` and `wait_s_max` (22) | Increase since the previous line. `Reused`, `Created`, `WarmHits`, `FalseWarm`, `Saturated`, `RateLimited`, `Rejected`, `Waits`, `Exhausted`, `Overflow`, `StaleLeases`, `LeasesExpired`, `IdleExpired`, `KeepalivePings`, `PingErrors`, `Prewarmed`, `Stopped`, `StopErrors`, `StopsAbandoned`, `StoreErrors`, `StoreBusy`, `HousekeepingErrors` | Running total (observable counter), `agentcore.session_pool.<counter>`, e.g. `agentcore.session_pool.reused`, unit `{event}` |
| `wait_s_total` | `WaitTime` (Seconds) | `agentcore.session_pool.wait_time` (s) |
| Sessions by state | `Free`, `Draining`, `Leased`, `Stopping` | `agentcore.session_pool.session.count` with attribute `agentcore.session_pool.session.state` = `free` / `draining` / `leased` / `stopping` |
| Capacity | `Capacity` | `agentcore.session_pool.session.max` |
| Callers waiting | `Waiting` | `agentcore.session_pool.session.pending_requests` |
| Saturation | `Saturation` (0 to 1) | None; divide leased by max |

Not exported: `reuse_rate` and `false_warm_rate` (compute them from the counts when you
chart; an average of ratios is not the overall ratio), and `wait_s_max` (the maximum
since start says nothing about the last minute).

### CloudWatch details

`EmfReporter(pool, namespace="AgentCoreSessionPool", dimensions=None, write=...)`; `write` defaults to printing the line to stdout and flushing.

- The only default dimension is `Runtime`: the runtime ID from the ARN, without the
  account ID.
- Each distinct set of dimension values adds 30 custom metrics, each billed. Never put a
  request or session ID in a dimension.
- Values CloudWatch would silently drop are rejected when the reporter is created: a
  namespace with characters other than letters, digits, spaces and `. - _ / # :`, one
  starting with `:` or `AWS/`, names or values too long, more than 30 dimensions, or a
  dimension named like one of the metrics.
- `emit()` returns `False` if nothing was written; those counts go out with the next
  line. A write that raises after delivering its line sends those counts twice: at least
  once, never lost.
- Creating a second reporter for the same pool logs a WARNING.

### OpenTelemetry details

`instrument_opentelemetry(pool, meter=None, attributes=None)`

- Names follow OpenTelemetry's database connection pool metrics (`db.client.connection.*`).
- `meter`: yours, or one named `agentcore_session_pool` from the global provider.
- Several pools can share a meter if each has different `attributes`, for example
  `attributes={"pool": "chat"}`. You may not set `agentcore.session_pool.session.state`
  yourself.
- A new pool that takes the attributes of a pool that is gone (for example rebuilt after
  a config change) continues its counts, so counters never go down.
- Each collection reads each pool's store once. With a shared store that is a network
  call, counted against the reader's timeout.

### Several processes

- Counters belong to the process that reports them: sum them.
- Session counts with the memory store are per process too. With a shared store, every
  process reports the same pool: take the maximum, not the sum.
- While the store is down, counters are still exported; only the session counts and
  `Saturation` are missing.
- Prefork servers: create the `EmfReporter` and call `instrument_opentelemetry()` in
  each worker after the fork.

## CloudWatch metrics from AgentCore itself

`[AWS]` `ActiveSessionCount` has one sample per minute. During the quota run the account
was full (2,500) for about 45 s, yet the samples read 1,492, 1,516 and 59. To know whether
you hit the quota, watch `Throttles` or `ServiceQuotaExceededException` itself, not this
metric.
