# agentcore-session-pool

Pool Amazon Bedrock AgentCore Runtime sessions the way you pool database connections. A
request borrows an idle session and returns it when done. Requests skip the cold start
of a new session (about 1.6 s), and idle sessions no longer fill the account's
active-session quota.

> **Stateless agents only.** Many users take turns on the same microVM. Your agent must
> not keep any user's data in memory or on disk between requests. This is a deliberate
> trade: you give up one-microVM-per-user isolation to get lower latency and fewer
> sessions. In a regulated industry, check that this is acceptable before you use it.

Status: 0.1.0, Alpha. Python 3.11 or later. Evaluate it outside production first.

This is an independent project. It is not affiliated with, endorsed by, or supported by
Amazon Web Services. Amazon Bedrock and AgentCore are trademarks of Amazon.com, Inc. or
its affiliates.

## The problem

AgentCore Runtime starts a dedicated microVM for each `runtimeSessionId`. Most consumer
apps use a new session ID for every new conversation. That causes two problems:

1. **Every new conversation pays a cold start.** The caller waits about 1.6 s longer for
   a new microVM, even when the agent does nothing. `[AWS]`
2. **Idle sessions fill the quota.** After a conversation ends, its session stays alive
   for the idle timeout (900 s by default) and holds a slot of the account's active
   session quota: 5,000 in us-east-1 and us-west-2, 2,500 in other Regions `[AWS docs]`.
   When the quota is full, a new session fails at once with
   `ServiceQuotaExceededException`. It does not queue, and boto3's standard retry mode
   does not retry it. `[AWS]`

A pool lets requests reuse sessions that are still alive. The number of sessions you
need then follows the number of requests in flight, not the number of conversations in
the last 15 minutes.

### Evidence labels

Numbers in these docs carry one of these labels:

| Label | Meaning |
| --- | --- |
| `[AWS]` | Measured on real AWS: ap-northeast-1, Runtime V2, client in Taiwan, 2026-12-15 |
| `[local]` | Measured on a laptop: local Redis, DynamoDB Local, PostgreSQL in Docker, fakes, or a simulator. Good for comparing options, not a cloud number |
| `[AWS docs]` | From AWS documentation |
| `[estimate]` | Calculated, not measured |

## Results

Measured on real AWS `[AWS]`. The test agent does not call a model; it returns at once,
so the numbers are platform overhead only.

**Cold starts** (200 requests per mode, 10 concurrent)

| | Cold starts | Extra latency p50 | p95 | p99 | Sessions used |
| --- | --- | --- | --- | --- | --- |
| No pool (new session per request) | 100% | 1,601 ms | 2,009 ms | 2,359 ms | 200 |
| Pool (reused requests) | 0% | 203 ms | 275 ms | 297 ms | 10 |

Extra latency = time the client waited − time the agent spent. It includes the network
round trip from Taiwan to Tokyo. On the platform side, CloudWatch `OverheadLatency` had a
median of about 1,400–1,500 ms for a new session and 67 ms for a reused one.

**Quota** (account limit: 2,500 active sessions)

| | Result |
| --- | --- |
| No pool | Opening about 22 new sessions per second, attempt 2,501 and later failed with `ServiceQuotaExceededException`, answered in about 170 ms (p50) |
| Pool | The same 2,553 requests used 16 sessions. All succeeded; 99.4% reuse; 0 false-warm |

Also observed `[AWS]`:

- While the quota was full, existing sessions kept working.
- Start-up time of a new session did not grow as the account filled from 0 to 2,500
  sessions (p50 per block of 500: 1,576 ms at the start, about 1,522 ms at the end).
- With a real LLM behind the agent, 1.4 s is a smaller share of total latency, but it
  still adds directly to time to first token.

## Install

```bash
pip install "agentcore-session-pool[aws]"            # boto3, for the built-in BotoRuntime
pip install "agentcore-session-pool[aws,redis]"      # + share a pool across processes via Redis
pip install "agentcore-session-pool[aws,dynamodb]"   # + or via DynamoDB (no VPC; boto3 >= 1.45)
pip install "agentcore-session-pool[aws,postgres]" "psycopg[binary]"  # + or via PostgreSQL
pip install "agentcore-session-pool[aws,otel]"       # + OpenTelemetry metrics
pip install agentcore-session-pool                   # core only (PyYAML); bring your own RuntimeClient
```

`[postgres]` installs `psycopg` and `psycopg-pool` but leaves the choice of libpq to you:
`psycopg[binary]` bundles it, `psycopg[c]` or a system libpq also work.

## Quick start

Minimal `config.yaml` (every key: [docs/configuration.md](docs/configuration.md)):

```yaml
runtime:
  arn: arn:aws:bedrock-agentcore:ap-northeast-1:123456789012:runtime/my-agent
  region: ap-northeast-1
pool:
  capacity: 100
```

```python
import json

import boto3
from botocore.config import Config

from agentcore_session_pool import BotoRuntime, SessionPool, load_config

cfg = load_config("config.yaml")
pool = SessionPool(cfg, BotoRuntime.from_config(cfg.runtime))

client = boto3.client(
    "bedrock-agentcore",
    region_name=cfg.runtime.region,
    config=Config(max_pool_connections=64),  # default is 10; keep it >= requests in flight
)


def ask(prompt: str) -> dict:
    with pool.session() as s:  # borrow; returned when the block ends
        resp = client.invoke_agent_runtime(
            agentRuntimeArn=cfg.runtime.arn,
            qualifier=cfg.runtime.qualifier,
            runtimeSessionId=s.id,
            payload=json.dumps({"prompt": prompt}).encode(),
        )
        body = json.loads(resp["response"].read())
        s.report(cold=body.get("cold_start"))  # the agent's flag: detects false-warm
        return body
```

`BotoRuntime` only does what the pool itself needs: read the runtime's timeouts, ping
sessions for keep-warm, and stop sessions. You call your agent with your own client. If
the block raises, the session is treated as broken and is stopped, not lent again.

With asyncio (FastAPI, aiohttp), use `async with`. Waiting for a session does not block
the event loop:

```python
async def ask_async(prompt: str) -> dict:
    async with pool.session() as s:
        body = await call_agent(s.id, prompt)  # your own async call, e.g. aioboto3
        await s.report_async(cold=body.get("cold_start"))
        return body
```

The async API runs each pool call on a thread of its own; see
[docs/api.md](docs/api.md#asyncio).

For the agent side (`warm_guard`), see [docs/agent-side.md](docs/agent-side.md).

## How it works, in short

- **Borrow and return.** Each request borrows once and returns once. Nothing is
  pre-warmed unless you run a `Keeper`.
- **LIFO.** The most recently returned session is lent first. Extra sessions sit idle
  until the runtime reclaims them, so the pool shrinks with no extra logic.
- **Leases with fencing tokens.** A holder that dies loses its lease after
  `lease_ttl_s`. The session is then stopped, never lent again, because the original
  request may still be running. A stale holder's return is rejected.
- **Reuse rules.** A session is lent only if it is more than `safety_margin_s` from its
  idle timeout and more than `lifetime_margin_s` from its maximum lifetime.
- **Stopping sessions still count.** A session on its way out holds its slot in
  `capacity` until the stop is confirmed.
- **Rate limit.** New sessions are limited to 20/s by default. AgentCore allows 25/s per
  account `[AWS docs]`.
- **The store is never a single point of failure.** If the store is down, callers get a
  fresh session (a cold start) instead of an error.

Details: [docs/how-it-works.md](docs/how-it-works.md).

## Choosing a store

Without a store argument, the pool lives in one process. To share one pool across
processes, machines or Lambda execution environments, use a shared store.

| | Memory (default) | Redis | DynamoDB | PostgreSQL |
| --- | --- | --- | --- | --- |
| Processes sharing a pool | One | Many | Many | Many |
| Needs a VPC | No | Yes (ElastiCache runs in a VPC) | No | Depends on the database (RDS runs in a VPC) |
| Clock for rate limit and Keeper lead | Process's own | Redis's | Each machine's | PostgreSQL's |
| One borrow + return `[local]` | No network | p50 0.43 ms, p99 0.54 ms | DynamoDB Local: p50 4 ms, p99 12 ms | p50 0.78 ms, p99 1.07 ms |
| Throughput of one pool | 600,000+/s single thread `[local]` | Ceiling not measured; ~6,000 borrow+return/s with 8 threads `[local]` | ~160 borrow+return/s per pool name `[estimate]` from DynamoDB's partition limit | Ceiling not measured; ~3,300/s with 8 threads `[local]` |
| Cost with no traffic | None | Node runs all the time (not priced) | Per request; ~US$0.45/month of reads per busy process `[estimate]` | None extra (some load on your database) |
| When the store fails | Can't (in process) | Fresh sessions (cold starts); returns are replayed on recovery | Same | Same |
| Tested on | Full test suite | Redis 7.4, standalone and one-node cluster | DynamoDB Local only | Local PostgreSQL 17 only |

The `[local]` latencies come from one Mac against servers in Docker (450 calls on one
thread, and 450 on each of 8 threads). Compare them with each other only; they say
nothing about cloud latency.

Store guides: [Redis](docs/stores/redis.md), [DynamoDB](docs/stores/dynamodb.md),
[PostgreSQL](docs/stores/postgresql.md). You can also implement the `SessionStore`
protocol yourself ([docs/how-it-works.md](docs/how-it-works.md#writing-your-own-store)).

## Documentation

| Page | Contents |
| --- | --- |
| [docs/how-it-works.md](docs/how-it-works.md) | Borrow/return, leases and fencing, LIFO, reuse rules, stopping, rate limit, store outages, fork |
| [docs/api.md](docs/api.md) | `SessionPool`, `pool.session()`, asyncio, `BotoRuntime`, errors |
| [docs/configuration.md](docs/configuration.md) | Every config key, default and validation rule |
| [docs/stores/redis.md](docs/stores/redis.md) | Sharing a pool through Redis |
| [docs/stores/dynamodb.md](docs/stores/dynamodb.md) | Sharing a pool through DynamoDB |
| [docs/stores/postgresql.md](docs/stores/postgresql.md) | Sharing a pool through PostgreSQL |
| [docs/lambda.md](docs/lambda.md) | Calling the pool from AWS Lambda |
| [docs/keep-warm.md](docs/keep-warm.md) | `Keeper`, leadership, the scheduled keep-warm example |
| [docs/metrics.md](docs/metrics.md) | `pool.stats`, `pool.metrics()`, CloudWatch EMF, OpenTelemetry |
| [docs/agent-side.md](docs/agent-side.md) | `warm_guard` and false-warm detection |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Development setup, test servers, CI |

## Limitations

- **Stateless agents only** (see the top of this page).
- **Not verified:** whether one session can be called by different user identities in
  turn (JWT, `runtimeUserId`). For a runtime with user-level authorization, this decides
  whether the pool can be used at all.
- **The memory store is per process.** `capacity` and `max_new_sessions_per_s` then
  apply to each process separately; all instances together must stay under the account
  quota and 25 new sessions/s. On AWS Lambda each execution environment would hold at
  most one session, so use a shared store there.
- **The DynamoDB store has run only on DynamoDB Local.** The PostgreSQL store has run
  only on a local PostgreSQL 17. Neither has run on AWS.
- **Redis:** multi-shard clusters, ElastiCache, MemoryDB and Valkey are not tested.
- **The rate limit counts only sessions the pool starts itself.** If a lent session was
  in fact already reclaimed (false-warm), AWS starts a new microVM that the limit does
  not see.
- **Prefork servers** (gunicorn `--preload`): a forked child starts with an empty pool;
  sessions from before the fork stay with the parent. Start `Keeper`, `EmfReporter` and
  OpenTelemetry after the fork.
- **The benchmark numbers above were not taken with `BotoRuntime`**, but with another
  implementation of the same interface. `BotoRuntime` itself was checked against a real
  runtime `[AWS]`: reading timeouts, ping, stop, borrow/return, `flush`, and a `Keeper`
  tick.
- **The async API is a thread wrapper**, not native async: each waiting call holds a
  thread.
- **Cost of a session idle for more than 2 minutes is not measured.**
- **The keep-warm Lambda example has not been deployed to AWS.**

## License

[MIT](LICENSE) © 2026 Ryan Li
