# Configuration

Load a YAML file with `load_config(path)`, or build from a dict with `from_dict(d)`. Both
return a frozen `Config` and validate it. To change a value, make a new one with
`dataclasses.replace()`.

```python
from agentcore_session_pool import from_dict

cfg = from_dict(
    {
        "runtime": {
            "arn": "arn:aws:bedrock-agentcore:ap-northeast-1:123456789012:runtime/my-agent"
        },
        "pool": {"capacity": 50},
    }
)
```

[`config.example.yaml`](../config.example.yaml) in the repository has every key with a
comment.

## Keys

### `runtime`

| Key | Default | Meaning |
| --- | --- | --- |
| `runtime.arn` | `""` | The agent runtime's ARN. Required by `BotoRuntime.from_config` |
| `runtime.qualifier` | `DEFAULT` | The endpoint |
| `runtime.region` | `""` | Empty: taken from the ARN |

### `pool`

| Key | Default | Meaning |
| --- | --- | --- |
| `pool.capacity` | `100` | Most sessions this pool holds at once, sessions being stopped included. An upper limit, not a number kept alive. Keep it below the account's active-session quota minus what other agents use |
| `pool.acquire_timeout_s` | `2.0` | When everything is lent out, how long a borrow waits |
| `pool.on_exhausted` | `error` | When a borrow gives up: `error` raises `PoolExhausted`; `overflow` starts an untracked session, stopped when returned |
| `pool.lease_ttl_s` | `120` | Lease length. Must exceed your longest single request; call `renew()` during streaming |
| `pool.max_new_sessions_per_s` | `20` | New sessions per second. AgentCore allows 25/s per account, shared by every endpoint and process: with N processes on the memory store, use 25 / N or less. `null` = no limit. With a shared store, it is the total of all processes. Overflow and store-outage sessions are not limited |
| `pool.new_session_burst` | `5` | After a quiet spell, this many may start back to back. At most `max_new_sessions_per_s + new_session_burst - 1` start in any one second: 24 with the defaults |
| `pool.max_waiters` | `null` | Callers allowed to wait at once. `null` = any number, `0` = never wait. Beyond it, a borrow acts at once per `on_exhausted` |
| `pool.housekeeping_interval_s` | `5` | How often borrowing triggers a housekeeping pass (take back expired leases, forget reclaimed sessions, retry stops) |

### `session`

| Key | Default | Meaning |
| --- | --- | --- |
| `session.idle_timeout_s` | `auto` | The runtime's idle timeout. `auto` reads it with `GetAgentRuntime` when the pool starts. If you set a number, it must match the runtime: a larger value lends sessions the runtime has already reclaimed (false-warm) |
| `session.max_lifetime_s` | `auto` | The runtime's maximum session lifetime; same rules |
| `session.safety_margin_s` | `60` | Don't lend a session this close to its idle timeout |
| `session.lifetime_margin_s` | `600` | Don't lend a session this close to its maximum lifetime |
| `session.on_retire` | `expire` | What happens to free sessions that may no longer be lent: `expire` leaves them to the runtime's idle timeout; `stop` has housekeeping stop them (`StopRuntimeSession`) at once, freeing their slots sooner |

If either timeout is `auto`, `GetAgentRuntime` is called. Setting both to numbers avoids
the call (and the `bedrock-agentcore-control` endpoint and permission).

### `keep_warm`

Only used by a running `Keeper` ([keep-warm.md](keep-warm.md)).

| Key | Default | Meaning |
| --- | --- | --- |
| `keep_warm.min_free` | `0` | Keep at least this many sessions lendable while a `Keeper` runs. `0` = off. **The only feature that costs extra** |
| `keep_warm.lead_s` | `60` | Ping an idle session this long before it would stop being lendable. Must be longer than the time between two `Keeper` ticks (use `120` for a 1-minute schedule) |

`keep_warm.schedule` and `keep_warm.timezone` were removed. A config that has them gets
a `ConfigError` telling you to run the `Keeper` on a schedule of your own.

## Validation

Every check raises `ConfigError`.

| Rule | When it is checked |
| --- | --- |
| Unknown keys, or a section that is not a mapping | Loading |
| Every value has the right type: e.g. `capacity: "100"` (quoted in YAML) fails; `true` is not a number; `on_exhausted` and `on_retire` must be one of their values | Loading |
| `session.idle_timeout_s`, `max_lifetime_s` are a number or `auto` | Loading |
| `pool.capacity >= 1` | Loading |
| `pool.lease_ttl_s > 0` and `pool.acquire_timeout_s >= 0` | Loading |
| `pool.max_new_sessions_per_s > 0` or `null` | Loading |
| `pool.new_session_burst >= 1` | Loading |
| `pool.max_waiters >= 0` or `null` | Loading |
| `pool.housekeeping_interval_s > 0` | Loading |
| `0 <= keep_warm.min_free <= pool.capacity` | Loading |
| `session.safety_margin_s` < idle timeout | Creating the pool (needs the resolved timeouts) |
| `session.lifetime_margin_s` < maximum lifetime | Creating the pool |
| `keep_warm.lead_s` < idle timeout − `safety_margin_s` | Creating the pool |
