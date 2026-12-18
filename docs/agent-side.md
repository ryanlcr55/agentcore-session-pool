# The agent side: `warm_guard`

The pool cannot see whether a lent session landed on the microVM it expected. The agent
can. In the agent, use `warm_guard` to report whether this call is the first one on this
microVM, and return the flag as `cold_start`:

```python
from agentcore_session_pool.agent import warm_guard


@app.entrypoint
def invoke(payload):
    cold = warm_guard.first_call()
    if payload.get("action") == "ping":  # sent only by a Keeper: don't call a model
        return {"ok": True, "cold_start": cold}
    result = run_agent(payload["prompt"])
    return {**result, "cold_start": cold}
```

On the caller side, pass the flag back with `s.report(cold=body.get("cold_start"))` (or
`pool.release(lease, cold=...)`). A reused session that reports `cold_start: true` is a
*false-warm*: the pool lent a session the runtime had already reclaimed. It is counted in
`false_warm`, and the store restarts that session's age.

## Details

- `warm_guard.first_call()` returns `True` exactly once per process, and is thread-safe.
  The flag lives at module level. A microVM restored from a snapshot restores it as
  `False`, so the first call in every new microVM reports `True` once.
- Generate any per-microVM random value (an ID, for example) on the first call, not at
  import time. Runtime V2 snapshots the state from before the server starts, so a value
  made at import would be the same in every microVM.
- **Ping.** `BotoRuntime.ping` sends `{"action": "ping"}` with content type
  `application/json`. Answer it without calling a model, and include `"cold_start"`. The
  reply may be plain JSON, an event stream (the last `data:` event counts), or JSON
  encoded twice. Only a literal `true` counts as cold. If you never run a `Keeper`, your
  agent never receives a ping.
- **Stateless.** Several users take turns on the same microVM. Keep nothing per user in
  memory or on disk between requests.
