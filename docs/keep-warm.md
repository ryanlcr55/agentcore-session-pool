# Keep-warm

Evidence labels are explained in the [README](../README.md#evidence-labels).

With steady traffic you don't need keep-warm: borrow and return alone gave 0% cold
starts in the AWS runs `[AWS]`. Keep-warm helps when requests can be more than the idle
timeout (15 minutes by default) apart, or before a known peak.

A `Keeper` keeps `keep_warm.min_free` sessions lendable. Each run (a *tick*) pings idle
sessions that are about to stop being lendable and starts new sessions until enough are
free. **This is the only feature that costs extra**: it keeps sessions alive on purpose.
When no `Keeper` runs, nothing is kept warm.

`[AWS]` Each new session cost about US$0.0004–0.0006 in the test runs, even with an
empty agent, from CloudWatch usage metrics × list prices (CloudWatch usage is a
monitoring estimate; the bill may differ). The cost of keeping a session alive past 2
minutes of idle time **has not been measured**.

## When to keep warm

The package has no notion of time of day. Whatever runs the `Keeper` decides when to
keep warm. In a long-running service, start a background thread:

```python
from agentcore_session_pool import Keeper

keeper = Keeper(pool)  # one per process; keep it
keeper.start()  # a tick every 5 s
keeper.stop()  # at shutdown: finish the current tick, hand over the lead
```

`start()` registers `stop()` to run at interpreter exit, so calling it yourself is
optional. Calling `start()` on a running keeper raises `RuntimeError`.

### API

| Call | What it does |
| --- | --- |
| `Keeper(pool, *, lead_ttl_s=30, name=None)` | `lead_ttl_s`: how long a lead lasts without a word from its keeper. `name`: keepers with the same name share one lead |
| `keeper.tick()` | One round: housekeeping, then keep-warm if `min_free > 0`. Returns `False` and does nothing while another keeper leads. Raises `StoreUnavailable` if the store can't be reached |
| `keeper.start(tick_s=5.0)` | `run()` in a daemon thread. Returns the stop `threading.Event` |
| `keeper.run(stop, tick_s=5.0)` | Tick every `tick_s` until `stop` is set, then resign. A failing tick is logged and counted in `housekeeping_errors`; the loop goes on |
| `keeper.stop(timeout=10.0)` | Stop the thread after its current tick and hand over the lead. `False` if the tick was still running at the timeout |
| `keeper.resign()` | Hand over the lead now |
| `keeper.leading` | Whether this keeper led at its latest tick |

`start()` and `run()` require `0 < tick_s <= lead_ttl_s / 2`. For a longer tick, raise
`lead_ttl_s`: for example `start(tick_s=60)` needs `lead_ttl_s=120`.

### What a tick does

1. Takes or renews the lead. Without it, returns `False`.
2. Runs a housekeeping pass (expired leases, reclaimed sessions, stops to retry).
3. If `min_free > 0`: borrows the most recently used lendable sessions (up to
   `min_free`) whose last use is within `keep_warm.lead_s` of the lending cutoff, pings
   them, and returns them. A session whose ping lands on a new microVM has its age reset.
   A session whose ping fails is stopped, not lent.
4. Starts new sessions until `min_free` are free, renewing the lead before each one. It
   stops early at `capacity`, when the rate limit says wait, or if the lead is lost.
   Sessions it starts count as `prewarmed`.

Set `keep_warm.lead_s` longer than the time between two ticks, or a session can stop
being lendable between them.

## Several processes: leadership

With a shared store, every process may run a `Keeper`. They take turns through the
store: one leads and keeps warm; the others' ticks do nothing (`tick()` returns `False`).

- A leader that stops (`stop()`, `run()` ending, `resign()`) hands over at once.
- A leader whose process dies keeps the lead until it runs out (`lead_ttl_s`, 30 s).
  Another keeper takes over at its next tick: at most about 35 s with the defaults.
- Each `Keeper` has its own identity. Create one per process and keep it. A new keeper
  each tick would wait for the previous one's lead to run out.
- A forked child's keeper always gets a new identity.
- Handovers are logged at INFO.
- Make `lead_ttl_s` longer than the slowest ping. A keeper stuck on one ping for longer
  loses the lead; the next leader then also fills the gap, and the extra sessions idle
  until the runtime reclaims them.
- Redis and PostgreSQL time the lead with the server's clock; DynamoDB with each
  machine's clock.

## Serverless: the scheduled example

[`examples/keep-warm/`](../examples/keep-warm/) is a Terraform module: EventBridge
Scheduler invokes a Lambda function on a schedule, and the function runs one tick per
call ([`handler.py`](../examples/keep-warm/handler.py)). The example uses `RedisStore`
only; for DynamoDB or PostgreSQL, change `_store()` in `handler.py` and the module's
network and IAM settings.

```hcl
module "keep_warm" {
  source = "./examples/keep-warm"

  enabled             = true                          # false: creates nothing, costs nothing
  min_free            = 10                            # 1-20
  schedule_expression = "cron(* 8-17 ? * MON-FRI *)"  # weekdays 08:00-17:59, a tick a minute
  schedule_timezone   = "Asia/Taipei"

  pool_config          = yamldecode(file("config.yaml"))  # the application's own config
  pool_name            = "my-agent"                       # the application's RedisStore name
  redis_url_secret_arn = aws_secretsmanager_secret.redis.arn
  subnet_ids           = var.private_subnet_ids           # must reach Redis and AgentCore
  security_group_ids   = [aws_security_group.keep_warm.id]
  lambda_zip           = "keep-warm.zip"                  # see the top of handler.py
}
```

Module inputs (see `variables.tf`): `enabled` (default `true`), `name`
(`agentcore-keep-warm`), `lambda_zip`, `pool_config`, `pool_name`, `min_free` (1–20),
`lead_s` (120), `schedule_expression` (`rate(1 minute)`), `schedule_timezone` (`UTC`),
exactly one of `redis_url` and `redis_url_secret_arn`, `subnet_ids`, `security_group_ids`,
`python_runtime` (`python3.13`), `architecture` (`arm64`), `log_retention_days` (14).
`pool_config.runtime` must have both `arn` and `region`. Outputs: `function_name`,
`schedule_name`.

### How it behaves

- **One tick at a time.** The function's reserved concurrency is 1. Every execution
  environment's `Keeper` uses the same name (`keep-warm-lambda`), so they share one lead:
  if a tick is cut off by the function timeout, the next call does not wait for its lead
  to run out. Sessions that tick had borrowed are taken back and stopped when their
  leases run out.
- **The pool survives a failed tick.** The pool holds returns Redis missed and replays
  them once Redis answers. It is rebuilt only if the Redis address changed (for example a
  rotated password in the secret).
- If a `Keeper` in a long-running service already leads, the Lambda tick does nothing and
  returns `led: 0`.
- **Invocation.** The schedule invokes the function asynchronously `[AWS docs]`. If the
  previous tick is still running, the new call is throttled and Lambda retries it for up
  to 60 s (the event's maximum age): it runs late, right after the previous tick, or is
  dropped after 60 s. A failed tick is not retried; the next one is a minute away.
- **Reserved concurrency needs room.** Lambda requires at least 100 unreserved concurrent
  executions in the account `[AWS docs]`. A new account limited to 10 must raise its
  limit before deploying.
- **`min_free` is at most 20.** A tick starts sessions one after another, about 2 s each
  `[AWS]`, and must finish within the function's 50 s timeout. Each AWS call waits at most
  3 s to connect and 10 s for an answer, with one retry, so one stuck call fails only that
  session.
- **When the schedule stops**, sessions idle until the runtime reclaims them. Nothing
  else to clean up.
- **`lead_s` defaults to 120 s** in the module, more than the 1-minute tick interval.
- **Stops run inside the tick** (`background_threads=0`), because Lambda freezes the
  environment when the handler returns.
- `pool_config`'s `capacity` and `max_new_sessions_per_s` must match the application's:
  they are shared through Redis.

### Alarms

- Lambda `Errors`: a tick failed (for example Redis unreachable).
- When ticks don't run at all, `Errors` stays 0. Also watch Scheduler
  `TargetErrorCount` and `InvocationDroppedCount` (`AWS/Scheduler`) and Lambda
  `AsyncEventsDropped`.

### Network and IAM

The function must reach Redis, and through a NAT gateway or VPC endpoints:
`bedrock-agentcore` (ping, stop), `bedrock-agentcore-control` (GetAgentRuntime; not
needed if `pool_config` sets both session timeouts), and `secretsmanager` when
`redis_url_secret_arn` is used. The module grants `InvokeAgentRuntime` and
`StopRuntimeSession` on the runtime and `<runtime>/runtime-endpoint/*`, `GetAgentRuntime`
on the runtime, and `secretsmanager:GetSecretValue` on the secret if given.

### What has been verified

- `terraform test` (`examples/keep-warm/tests/`, with a mocked AWS provider; creates
  nothing) checks enabled, disabled, and VPC + Secrets Manager setups, and that three
  wrong settings are rejected. CI runs it.
- `handler.py`, packaged as a zip (arm64, Python 3.13, about 23 MB), ran ticks against a
  local Redis with a stand-in runtime; the warmed sessions were then lent by the
  application's pool `[local]`.
- **It has never been deployed to or run on AWS.**
