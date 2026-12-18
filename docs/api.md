# API

Everything below is importable from `agentcore_session_pool` unless noted.
Evidence labels are explained in the [README](../README.md#evidence-labels).

## SessionPool

```text
SessionPool(
    config,                  # Config, from load_config() or from_dict()
    runtime,                 # a RuntimeClient, e.g. BotoRuntime
    store=None,              # None: a MemoryStore (this process only)
    *,
    clock=None,              # replaces every time source; for tests and simulations
    owner=None,              # name recorded on leases; default "pool-<random>"
    background_threads=2,    # threads for stops and housekeeping; 0 runs them inline
)
```

The constructor validates the config. If `session.idle_timeout_s` or
`session.max_lifetime_s` is `auto`, it calls `runtime.get_lifecycle()` once (with
`BotoRuntime`, that is `GetAgentRuntime`).

### Borrowing

| Call | What it does |
| --- | --- |
| `pool.session(timeout=None)` | A context manager for `with` or `async with`. Yields a `Borrowed`. Returned when the block ends. If the block raises (or is cancelled), the session is stopped, not lent again |
| `pool.acquire(timeout=None)` | Blocking borrow; returns a `Lease`. Waits up to `timeout` (default `pool.acquire_timeout_s`). Raises `PoolExhausted`, or returns an overflow lease with `on_exhausted: overflow` |
| `pool.try_acquire()` | Non-blocking. A `Lease`, or `None` if nothing is free and no new session may start now (or the store was busy) |
| `pool.release(lease, *, healthy=True, cold=None)` | Return a session. `healthy=False` stops it instead of lending it again. `cold` is the same as calling `report()` |
| `pool.renew(lease)` | Extend a lease by `lease_ttl_s`. `False` once the lease is known to be lost; `True` while the store cannot be reached |
| `pool.report(lease, cold)` | Feed back the agent's `cold_start` flag. A reused session that reports `True` counts as `false_warm` |

A `pool.session()` object can be used for one block at a time; entering it again while
in use raises `RuntimeError`. Call `pool.session()` again for another block.

`Borrowed` (what the block yields) has:

- `id`: the session ID to pass as `runtimeSessionId`
- `lease`: the `Lease`
- `healthy`: set it to `False` to have the session stopped on return
- `report(cold)`, `renew()`, `report_async(cold)`, `renew_async()`

`Lease` is a frozen dataclass: `session_id`, `token` (fencing token), `owner`,
`expires_at`, `reused` (`True` if an existing session was lent), `managed` (`False` for
overflow and store-outage sessions, which the store does not track).

### Operations

| Call | What it does |
| --- | --- |
| `pool.flush(timeout=30.0)` | After deploying a new runtime version: no currently pooled session is lent again. Free ones are stopped now; leased ones are stopped when returned. Waits up to `timeout` for the stops. Returns how many were stopped |
| `pool.join(timeout=10.0)` | Wait for queued stops and housekeeping, e.g. before the process exits. `False` if the timeout ran out |
| `pool.housekeep()` | Force a housekeeping pass. Raises `StoreUnavailable` if the store fails |
| `pool.on_saturated(callback)` | `callback(PoolState)` at most once a second when a caller finds the pool full |
| `pool.state()` | A `PoolState` (`free`, `draining`, `leased`, `stopping`, `total`), or `None` while the store is down |
| `pool.metrics()` | A dict of counters plus `capacity`, `waiting`, and the store's counts; see [metrics.md](metrics.md) |
| `pool.stats` | The `Stats` counters (see [metrics.md](metrics.md)) |
| `pool.waiting` | Callers blocked in `acquire()` now |

```python
pool.on_saturated(lambda state: alert(state))  # at most once a second
pool.flush()  # after deploying a new runtime version
pool.metrics()  # reuse_rate, false_warm, saturation, rate_limited, ...
pool.state()  # free, leased, stopping, ...; None while the store is down
pool.join(timeout=10)  # before exit: let background stops finish
```

`state()` and `flush()` have no async versions. Called from a coroutine they block the
event loop for one store round trip.

## asyncio

`pool.session()` also works with `async with`. There are also `await
pool.acquire_async(timeout=None)`, `await pool.release_async(lease, *, healthy=True,
cold=None)`, `await pool.renew_async(lease)`, `await pool.report_async(lease, cold)`.

- **Threads, not native async.** Each async call runs the pool's blocking call on a new
  thread of its own. It does not use the event loop's default executor, which belongs to
  your application and has few threads; waiting callers would fill it. A waiting call
  costs one parked thread, as it does for a synchronous caller.
- **Cancellation.** If the request is cancelled (for example the client disconnects),
  the session is treated like one whose block raised: it is not lent again. If the
  caller is cancelled while still waiting for a session, the session it gets is returned
  to the pool, whether it arrived before or after the cancellation.
- `contextvars` (trace or request IDs) are carried into the pool's calls.
- **Thread limit.** A process can start only so many threads (about 4,000 on macOS,
  about 1,000 on Lambda, possibly fewer in a container). When no thread can be started,
  a borrow raises `RuntimeError` and takes nothing; a return runs on the event loop
  instead, so it is never lost. `[local]` 6,000 calls competing for 20 sessions: 1,885
  got `RuntimeError`, and the pool lost no session. Use `pool.max_waiters` to cap the
  number of waiting callers; callers beyond it get `PoolExhausted` at once.
- Calls on a closed event loop still return what they borrowed, from their own thread.

## RuntimeClient and BotoRuntime

The pool needs three things from a runtime (`RuntimeClient` protocol):

| Method | Meaning |
| --- | --- |
| `get_lifecycle() -> (idle_timeout_s, max_lifetime_s)` | The runtime's configured timeouts |
| `ping(session_id) -> bool` | A cheap invoke that restarts the idle timer. `True` if it landed on a new microVM |
| `stop(session_id) -> None` | Stop the session now. Raise if that failed; a session already gone is not an error |

`BotoRuntime` implements it with boto3 (`[aws]` extra):

```python
from botocore.config import Config

from agentcore_session_pool import BotoRuntime

runtime = BotoRuntime.from_config(
    cfg.runtime,  # arn, qualifier, region (empty: taken from the ARN)
    config=Config(connect_timeout=5, read_timeout=30, retries={"mode": "standard"}),
)
# or: BotoRuntime(arn, region=None, qualifier="DEFAULT", config=None, session=None)
```

- `config`: a botocore `Config` for both of its clients. Left out, boto3's defaults
  apply (60 s to connect, 60 s to read).
- `session`: a boto3 `Session` to make the clients from (a profile, credentials).
- `from_config` raises `ConfigError` if `runtime.arn` is empty.
- `get_lifecycle` calls `GetAgentRuntime`. `ping` sends `{"action": "ping"}` with
  `InvokeAgentRuntime` and reads `cold_start` from the reply (plain JSON, an event
  stream, or JSON encoded twice). Only a literal `true` counts as a cold start. `stop`
  calls `StopRuntimeSession`.

Checked against a real runtime `[AWS]`: `get_lifecycle` read (900, 28800); a ping on a
new session reported a cold start (1.7–2.0 s) and the next ping on it did not (about
0.2 s); `stop` returned HTTP 200, and a ping right after it landed on a new microVM
(cold, about 1.5 s); stopping a session already stopped (0, 1, 3, 6 s later) or never
used returned 404 `ResourceNotFoundException`. No 409 was seen.

IAM for `BotoRuntime`: `bedrock-agentcore:InvokeAgentRuntime` and
`bedrock-agentcore:StopRuntimeSession` on the runtime and on
`<runtime ARN>/runtime-endpoint/*` (both are checked), and
`bedrock-agentcore:GetAgentRuntime` on the runtime if a timeout is `auto`.

## Errors

All derive from `SessionPoolError`.

| Error | When |
| --- | --- |
| `ConfigError` (also a `ValueError`) | A config value is missing, has the wrong type or is out of range |
| `PoolExhausted` | No session within `acquire_timeout_s`, or `max_waiters` already waiting (with `on_exhausted: error`) |
| `StoreUnavailable` | The store cannot be reached. The pool handles it; you see it only from `housekeep()`, `flush()`, `Keeper.tick()`, or a store you call directly |
| `StoreBusy` (a `StoreUnavailable`) | The store is up but could not take the call in time |

`new_session_id()` returns a new ID (`pool-` plus 32 hex characters; AgentCore requires
at least 33 characters).
