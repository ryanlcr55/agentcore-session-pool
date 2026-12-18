# Calling the pool from AWS Lambda

Evidence labels are explained in the [README](../README.md#evidence-labels).

When the caller is a Lambda function, create the pool outside the handler so later calls
in the same execution environment reuse it (and its store connections), and use a shared
store:

```python
import json
import os

import boto3

from agentcore_session_pool import BotoRuntime, RedisStore, SessionPool, load_config

cfg = load_config("config.yaml")  # packaged with the handler
pool = SessionPool(
    cfg,
    BotoRuntime.from_config(cfg.runtime),
    store=RedisStore.from_url(os.environ["POOL_REDIS_URL"], name="my-agent"),
)
client = boto3.client("bedrock-agentcore", region_name=cfg.runtime.region)


def handler(event, context):
    with pool.session() as s:
        resp = client.invoke_agent_runtime(
            agentRuntimeArn=cfg.runtime.arn,
            qualifier=cfg.runtime.qualifier,
            runtimeSessionId=s.id,
            payload=json.dumps(event).encode(),
        )
        return json.loads(resp["response"].read())
```

## Use a shared store

Use `RedisStore`, `DynamoDBStore`, or `PostgresStore` (through RDS Proxy). A standard
Lambda execution environment handles one request at a time. With the memory store each
environment has its own pool, so:

- only the next call in the same environment can reuse a session;
- `capacity` and `max_new_sessions_per_s` apply per environment and cannot keep the
  account under 25 new sessions/s;
- when Lambda retires an environment, nobody stops its sessions. They hold quota slots
  until their idle timeout.

## Background threads freeze

Lambda freezes the environment when the handler returns. A `StopRuntimeSession` still
queued on a background thread waits for the next call, or never runs if the environment
is retired.

- **Pooled sessions are safe.** A session to be stopped is recorded as *stopping* in the
  store, and any environment retries it after 30 s. `[local]` A process killed after a
  return but before the stop: another process stopped the session 31 s later.
- **Untracked sessions are not.** Sessions started while the store was unreachable, or
  with `on_exhausted: overflow`, are not in the store. If their stop does not run, each
  holds a quota slot until its idle timeout (15 minutes by default).
- `background_threads=0` is not recommended for callers: the stop would then run inside
  the request, and the response would wait for `StopRuntimeSession`.

## Timeouts

- **`lease_ttl_s` should not be shorter than the function timeout.** When a function
  times out, Lambda ends it; the return at the end of the `with` block may not run. The
  session is then taken back and stopped after its lease runs out, which is correct, since
  the request may still be running on AgentCore. If the lease is shorter than the
  function timeout, a long request that is still running normally is taken back. For
  streaming or long requests, call `renew()`.
- **`acquire_timeout_s` should be much shorter than the function timeout.** Waiting for
  a session counts toward the function's duration and cost.

## Connections after a freeze

`[local]` (a local Redis, not Lambda):

- A connection closed by the Redis side: the next call reconnected automatically, about
  2 ms extra.
- A connection forgotten by a NAT or firewall (no answer): the first call waited 0.5 s
  (`timeout_s`), then the resend succeeded.

In both cases the caller borrowed the same session as before, and no store error was
counted.

## Network

The function must run in subnets that reach your store (Redis and RDS live in a VPC;
DynamoDB does not need one), and reach these endpoints through a NAT gateway or VPC
endpoints:

- `bedrock-agentcore`: calling the agent, stopping sessions;
- `bedrock-agentcore-control`: reading the runtime's timeouts when the pool is created.
  Not needed if the config sets both `session.idle_timeout_s` and
  `session.max_lifetime_s`.

## Keep-warm and metrics

- Keep-warm can be another Lambda function: the scheduled example in
  [keep-warm.md](keep-warm.md), pointed at the same Redis and `name`.
- Metrics: call `EmfReporter.emit()` at the end of each invocation
  ([metrics.md](metrics.md)). Create the reporter once, outside the handler.

## Not tested

- Running a caller on real Lambda. The notes above come from local tests that simulate
  the same conditions.
- Lambda SnapStart.
