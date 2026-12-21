# How it works

## The model: borrow and return

Each request borrows one session and returns it when done. The pool does not pre-warm
anything. `keep_warm.min_free` is 0 by default, and keep-warm is the only feature that
costs extra money ([keep-warm.md](keep-warm.md)).

`pool.capacity` is an upper limit, not a number of sessions kept alive. The number of
live sessions moves between 0 and `capacity` with traffic.

| Situation | What the pool does |
| --- | --- |
| A lendable session is free | Lends the most recently returned one (LIFO) |
| None free, below `capacity` | Starts a new one (a cold start; it can be reused afterwards) |
| None free, no new-session slot left under the rate limit | Waits for a return or the next slot, up to `acquire_timeout_s` |
| None free, at `capacity` | Waits for a return, up to `acquire_timeout_s`; then raises `PoolExhausted`, or starts an overflow session if `on_exhausted: overflow` |
| `max_waiters` callers already waiting | Does not wait: `PoolExhausted`, or overflow |
| A session is close to its idle timeout or maximum lifetime | Not lent; left for the runtime to reclaim |
| A holder never returned (it crashed) | After the lease runs out, the session is stopped, never lent again |
| A session to be stopped is not stopped yet | Still counted in `capacity`; the stop is retried every 30 s, given up at the idle timeout |
| A stale holder returns or renews | Rejected by the fencing token |
| A reused session reports a cold start | Counted as `false_warm` |
| The store cannot be reached | The caller gets a fresh session ID (no error) |
| The store is busy (`StoreBusy`) | Waits, as for a full pool |

An overflow session is not tracked by the store. It is stopped when it is returned.

Nothing needs to run in the background for this. Taking back expired leases and
forgetting reclaimed sessions happen during borrowing, at most every
`pool.housekeeping_interval_s` (5 s), on a background thread.

## Leases and fencing tokens

A borrow creates a lease (`Lease`) with a fencing token and an expiry
(`lease_ttl_s`, 120 s by default). Make `lease_ttl_s` longer than your longest single
request. For streaming or long requests, call `renew()` on the borrowed session.

When a lease runs out, the next housekeeping pass moves the session to *stopping* and
stops it. It is never lent again, because the original request may still be running on
that microVM. If the original holder later calls `release()` or `renew()`, its token no
longer matches; the call is ignored and counted in `stale_leases`.

Lease expiry uses each machine's wall clock, because leases are compared across
processes. With a shared store, keep machine clocks within a small fraction of
`lease_ttl_s` (NTP is enough).

## LIFO and scale-down

The most recently returned session is lent first. Traffic concentrates on a few
sessions; the others sit idle until the runtime reclaims them at the idle timeout. The
pool needs no scale-down algorithm. When a session has been idle for the full idle
timeout, housekeeping forgets it (`idle_expired`).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/lifo-dark.svg">
  <img alt="LIFO: the most recently returned sessions are lent again and again; the rest idle out and AWS reclaims them." src="assets/lifo-light.svg" width="760">
</picture>

## When a session may be lent

A free session is lent only if both hold:

- Its last use is more than `session.safety_margin_s` (60 s) away from the idle
  timeout.
- Its creation is more than `session.lifetime_margin_s` (600 s) away from the maximum
  lifetime.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/lendable-dark.svg">
  <img alt="A free session may be lent until 60 seconds before its idle timeout. In the last 60 seconds it is not lent, and at 900 seconds AWS reclaims it." src="assets/lendable-light.svg" width="760">
</picture>

The idle timeout and maximum lifetime default to `auto`: the pool reads them from the
runtime with `GetAgentRuntime` when it starts, so the two cannot disagree. A
default runtime reported 900 s and 28,800 s.

A free session that fails these rules is *draining*. It is not lent. By default
(`session.on_retire: expire`) it is left for the runtime to reclaim. With
`on_retire: stop`, housekeeping stops draining sessions at once, which frees their slots
sooner. Either way, when the pool is full, a borrow that needs a new session stops one
draining session to make room.

## False-warm detection

A *false-warm* is a session the pool thinks is alive, but the runtime has already
reclaimed: the request lands on a new microVM and pays a cold start anyway. The agent
reports whether this call was the first on its microVM (see
[agent-side.md](agent-side.md)), and the caller passes the flag to `s.report(cold=...)`.
A reused session that reports cold is counted in `false_warm`, and the store restarts
the session's age. 0 false-warms were seen in the AWS runs.

## Stopping sessions count toward capacity

When a session leaves lending (returned as unhealthy, lease expired, draining with
`on_retire: stop`, `flush()`), the store marks it *stopping*. It is never lent again, but
it still counts toward `capacity` until `StopRuntimeSession` succeeds and the store is
told. The microVM is still alive at AWS until then, so it still holds a quota slot.

- Stops run on the pool's background threads (`background_threads`, default 2), not on
  the request path.
- If a stop fails, or its process dies first, any process sharing the store retries it
  after 30 s (`stops_due`).
- If a stop never succeeds, the store gives up once the session has been idle for the
  idle timeout (`stops_abandoned`): the runtime reclaims it by then. For a session taken
  back from an expired lease, the idle time counts from when it was taken back.
- A process remembers which stops it has already queued, so it does not send the same
  stop twice when the store offers it again.

`BotoRuntime.stop` treats a 404 `ResourceNotFoundException` as "already stopped" only if
the message names the session. A wrong runtime ARN or qualifier also returns 404, with a
different message; that one is raised, so the pool logs it and retries. Both behaviors
were observed on a real runtime. If AWS changes the message, the failure is on
the safe side: the stop is retried, then abandoned at the idle timeout, and each such
session holds its slot up to 15 minutes longer.

## Rate limit on new sessions

AgentCore allows 25 new sessions per second per account, shared by every endpoint and
every process. Above that, requests are throttled.

The pool keeps itself under `pool.max_new_sessions_per_s` (default 20) with a burst of
`pool.new_session_burst` (default 5). The algorithm is GCRA, a token bucket stored as
one timestamp. In any one second at most `rate + burst - 1` new sessions start: 24 with
the defaults. When no slot is left, callers wait for a returned session or for the next
slot, within `acquire_timeout_s`. The waiting callers share one booking of the next slot,
so a slot they don't use is handed back.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/rate-limit-dark.svg">
  <img alt="With the defaults, 5 new sessions may start at once, then one every 0.05 seconds: 24 in the first second, then 20 per second." src="assets/rate-limit-light.svg" width="760">
</picture>

In a load test, 200 requests arriving at once with the default settings waited
p50 1.8 s, p99 2.7 s; without a limit, 200 sessions started at once.

- With the memory store, the limit is per process.
- With a shared store, the schedule lives in the store and all processes share one
  rate. Redis and PostgreSQL time it with the server's clock; DynamoDB uses each
  machine's clock (see its page).
- Overflow sessions and fallback sessions during a store outage are **not** rate
  limited. Limiting them would turn a store outage into errors.
- Whether AgentCore's 25/s is a token bucket or a fixed window is not documented.

## When the store fails

The pool must not become a single point of failure.

- **Store unreachable** (`StoreUnavailable`): `acquire` returns a fresh, unmanaged
  session ID. That request pays a cold start, but succeeds. Waiting callers fall back
  too, at once.
- **Returns during an outage are kept.** The pool remembers returns it could not deliver
  and replays them when the store answers again: at the start of the next housekeeping
  pass (before expired leases are reaped, so they are not mistaken for lost leases), or in
  the background after the next successful borrow. With Redis frozen for 1.1 s and 9
  sessions returned meanwhile, all 9 came back to the pool after recovery, none stopped.
- **Store busy** (`StoreBusy`, a subclass of `StoreUnavailable`): the store answered,
  but could not take the call in time (all connections in use, throttled). A borrow
  waits as for a full pool instead of starting a session: the store is loaded, not down,
  and `capacity` still applies. Counted in `store_busy`, not `store_errors`.
- **Logging.** Callers keep being served, so only logs and counters show the problem.
  The pool writes at most one WARNING every 30 s per kind of trouble (busy, down) on the
  `agentcore_session_pool` logger, and counts each failed call in `stats.store_errors`
  or `stats.store_busy`. Errors that are not outages (permission denied, read-only
  replica, wrong key type) are handled the same way: service continues, every request
  is a cold start, and this log line is how you notice.
- `pool.state()` returns `None` while the store is down; `pool.metrics()` leaves out the
  five values it reads from the store. Neither raises.
- `renew()` returns `True` while the store is down (the lease is not known to be lost).
- The shared stores pause after finding the server unreachable: for
  `outage_pause_s` (1 s) every call fails at once, then one call tries again while the
  rest keep failing fast. Callers do not each sit out a timeout.

## Waiting for a session

A waiting caller sleeps on a condition variable; no lock is held across store calls,
runtime calls or callbacks. Each return wakes one waiter.

- **Memory store:** no polling. Waiters re-check every 0.5–1 s as a safety net.
- **Shared store:** a return may happen in another process, so the store is polled,
  starting at 25 ms and doubling up to 100 ms, with jitter. Only one waiter per process
  polls at a time; the others wait for a local return, the rate-limit alarm, or a check
  every 2.5–5 s. When a waiter finds a session, the next waiter looks at once.

2,000 asyncio callers competing for 20 sessions on Redis were all served within 4.5 s,
with no cold starts and no timeouts.

`pool.on_saturated(callback)` is called at most once a second when a caller finds the
pool full. A callback that raises does not affect the borrow.

## Fork (prefork servers)

With gunicorn `--preload` or `multiprocessing` using fork, a child process gets reset
state: new locks, no waiters, empty background queue, counters from zero, and an empty
memory store. Sessions from before the fork stay with the parent. Shared stores made by
`from_url` / `from_table` open new connections in the child on first use; a store built
around a client or connection pool you passed in must be created after the fork.
Start `Keeper`, `EmfReporter` and `instrument_opentelemetry()` in each worker after the
fork.

From Python 3.12, forking a process that has threads emits a `DeprecationWarning`. You
may see it when you fork while the pool's background threads are alive.

## Writing your own store

A store implements the `SessionStore` protocol in
`agentcore_session_pool.stores` (`stores/base.py`). The types it uses (`Lease`,
`PoolState`, `ReapResult`, `ReleaseResult`, `Grant`, `StoreUnavailable`, `StoreBusy`) are
exported from `agentcore_session_pool.stores`.

- **Every method is one atomic step.** The pool never reads in one call and writes in
  another, so a store only needs each method to be atomic (a Lua script, a conditional
  update, one SQL statement).
- Raise `StoreUnavailable` when the store cannot be reached, and `StoreBusy` when it is
  up but overloaded.
- Set `shared = False` if only one process uses the store. Waiters then do not poll,
  and the pool keeps the rate limit itself. Otherwise (the default, `True`) the rate
  schedule (`take_grant`, `book_grant`, `return_grant`) lives in the store.
- A store with its own clock should use it for the schedule and for `lead`, and ignore
  `now`.
- `tests/store_contract.py` has the shared contract tests. A test class that inherits
  `StoreContract` runs them against your store.
