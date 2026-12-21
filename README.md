# agentcore-session-pool

[![CI](https://github.com/ryanlcr55/agentcore-session-pool/actions/workflows/ci.yml/badge.svg)](https://github.com/ryanlcr55/agentcore-session-pool/actions/workflows/ci.yml)
![Python 3.11 – 3.15](https://img.shields.io/badge/python-3.11%20%E2%80%93%203.15-blue)
[![License: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)

A session pool for Amazon Bedrock AgentCore Runtime. Requests borrow a warm session and
return it when done, the way a database driver pools connections. They skip the cold
start of a new microVM, and idle sessions stop piling up against the account's session
quota.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/ryanlcr55/agentcore-session-pool/main/docs/assets/latency-dark.svg">
  <img alt="Extra latency of every request: p50 1,601 ms with a new session each, 203 ms with a reused session from the pool" src="https://raw.githubusercontent.com/ryanlcr55/agentcore-session-pool/main/docs/assets/latency-light.svg" width="880">
</picture>

> **For stateless agents only.** Requests from different users take turns on the same
> microVM, so your agent must not keep any user's data in memory or on disk between
> requests.

## Why

AgentCore Runtime runs each `runtimeSessionId` in a microVM of its own. Most apps start a
new session for every conversation, and that costs twice:

- **A cold start on every new conversation.** A new session adds about 1.6 s before the
  agent runs at all.
- **Idle sessions hold the quota.** A session stays alive for its idle timeout (15
  minutes by default) after the last request, counting against the account's active
  session quota (2,500 in most Regions). Once it is full, new sessions fail at once with
  `ServiceQuotaExceededException`.

With a pool, the sessions you need follow the requests in flight, not the conversations
of the last 15 minutes.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/ryanlcr55/agentcore-session-pool/main/docs/assets/concept-dark.svg">
  <img alt="Without a pool, three requests start three microVMs, each with a cold start. With a pool, requests taking turns share one microVM, and only the first pays a cold start." src="https://raw.githubusercontent.com/ryanlcr55/agentcore-session-pool/main/docs/assets/concept-light.svg" width="880">
</picture>

## Features

- `with pool.session() as s:` borrows a session and returns it, also with `async with`.
- Reuses the most recently returned session first, so spare sessions idle out on their
  own and the pool shrinks without any tuning.
- Only lends sessions that are safely inside the runtime's idle timeout and maximum
  lifetime, read from the runtime itself.
- Leases with fencing tokens: a session whose holder crashed is stopped, never lent to
  someone else while the old request may still be running.
- Keeps new sessions under AgentCore's limit of 25 per second.
- Shares one pool across processes, containers and Lambda functions through Redis,
  DynamoDB or PostgreSQL.
- Keeps serving when the shared store is down: requests get a fresh session, and returns
  are replayed once the store is back.
- Optional keep-warm, and metrics for CloudWatch (EMF) and OpenTelemetry.
- Typed, with one dependency (PyYAML) in the core.

## Installation

The package is not on PyPI yet. Install it from GitHub:

```bash
pip install "agentcore-session-pool[aws] @ git+https://github.com/ryanlcr55/agentcore-session-pool"
```

Extras: `aws` (boto3), `redis`, `dynamodb`, `postgres` and `otel`. For PostgreSQL, also
install a libpq build such as `psycopg[binary]`.

## Quick start

`config.yaml` ([all settings](docs/configuration.md)):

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
    config=Config(max_pool_connections=64),  # at least the requests in flight
)


def ask(prompt: str) -> dict:
    with pool.session() as s:
        resp = client.invoke_agent_runtime(
            agentRuntimeArn=cfg.runtime.arn,
            qualifier=cfg.runtime.qualifier,
            runtimeSessionId=s.id,
            payload=json.dumps({"prompt": prompt}).encode(),
        )
        return json.loads(resp["response"].read())
```

You keep calling your agent with your own client; the pool only hands out session IDs.
If the block raises, the session is treated as broken and stopped instead of being lent
again.

With asyncio:

```python
async with pool.session() as s:
    body = await call_agent(s.id, prompt)
```

To catch sessions that were reclaimed behind the pool's back, have the agent report its
own cold starts: see [docs/agent-side.md](docs/agent-side.md).

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/ryanlcr55/agentcore-session-pool/main/docs/assets/how-it-works-dark.svg">
  <img alt="SessionPool runs inside your app process: it lends a session ID, your code invokes AgentCore Runtime with it, then returns it. A shared store lets many processes use one pool." src="https://raw.githubusercontent.com/ryanlcr55/agentcore-session-pool/main/docs/assets/how-it-works-light.svg" width="880">
</picture>

The pool is a library inside your process, not a service. It keeps a list of sessions:
which are free, which are lent and until when. A borrow takes the most recently returned
free session, or starts a new one when there is none and `capacity` allows. A return
makes the session free again. Every step is a single atomic operation on the store, so
two callers never get the same session.

Leases, rate limiting and what happens when the store fails are covered in
[docs/how-it-works.md](docs/how-it-works.md).

## Sharing a pool

By default the pool lives in memory, one per process. That is right for a single
process. With several workers, containers or Lambda functions, separate pools each count
`capacity` and the rate limit on their own and cannot lend each other's idle sessions.
Give them a shared store and they use one pool:

```python
from agentcore_session_pool import RedisStore

store = RedisStore.from_url("redis://my-redis:6379/0", name="my-agent")
pool = SessionPool(cfg, BotoRuntime.from_config(cfg.runtime), store=store)
```

Processes that pass the same `name` share a pool.

| Store | Use it when | Guide |
| --- | --- | --- |
| Memory (default) | One process | |
| `RedisStore` | You run Redis; the fastest shared option | [Redis](docs/stores/redis.md) |
| `DynamoDBStore` | You want nothing to run and no VPC; up to roughly 160 requests per second per pool | [DynamoDB](docs/stores/dynamodb.md) |
| `PostgresStore` | You already run PostgreSQL | [PostgreSQL](docs/stores/postgresql.md) |

Latency, throughput, cost and what each has been tested on:
[comparing stores](docs/stores/comparison.md).

## Benchmarks

Run on 2026-12-15 in ap-northeast-1 (Runtime V2), with the client in Taiwan. The test
agent returns at once, so the numbers are platform overhead; with a real model behind
the agent, the same overhead adds to the time to the first token.

| 200 requests, 10 concurrent | Cold starts | p50 | p95 | p99 | Sessions |
| --- | --- | --- | --- | --- | --- |
| New session per request | 100% | 1,601 ms | 2,009 ms | 2,359 ms | 200 |
| Pool | 0% | 203 ms | 275 ms | 297 ms | 10 |

Latency is the time the client waited minus the time the agent spent, including the
network round trip from Taiwan to Tokyo. The pool row counts reused sessions; the 10
requests that opened them were cold starts like any other.

Against the account quota of 2,500 sessions, 2,553 requests with a new session each
filled it, and the last 53 failed with `ServiceQuotaExceededException`. Through the pool,
the same 2,553 requests used 16 sessions and all succeeded.

## Caveats

- **Stateless agents only.** See the note at the top.
- **Different user identities on one session have not been tested.** If your runtime
  authorizes per user (JWT or `runtimeUserId`), check that it accepts a session first
  used by someone else.
- **Without a shared store, every process has its own pool.** All of them together must
  stay under the account quota and 25 new sessions per second.

The project is at version 0.1 (alpha): try it outside production first. The full list,
including what has not been tested yet, is in [docs/limitations.md](docs/limitations.md).

## Documentation

- [How it works](docs/how-it-works.md): leases, reuse rules, rate limit, store outages
- [API](docs/api.md) and [configuration](docs/configuration.md)
- Shared stores: [comparison](docs/stores/comparison.md), [Redis](docs/stores/redis.md),
  [DynamoDB](docs/stores/dynamodb.md), [PostgreSQL](docs/stores/postgresql.md)
- [Calling the pool from AWS Lambda](docs/lambda.md)
- [Keep-warm](docs/keep-warm.md) and [metrics](docs/metrics.md)
- [Agent side: reporting cold starts](docs/agent-side.md)
- [Limitations](docs/limitations.md)

## Contributing

Issues and pull requests are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) covers the
development setup and the test servers.

## License

[MIT](LICENSE) © 2026 Ryan Li

This is an independent project, not affiliated with or endorsed by Amazon Web Services.
Amazon Bedrock and AgentCore are trademarks of Amazon.com, Inc. or its affiliates.
