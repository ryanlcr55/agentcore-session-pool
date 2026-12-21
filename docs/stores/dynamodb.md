# Sharing a pool through DynamoDB

Evidence labels are explained in the [README](../../README.md#evidence-labels).

> **Tested only on DynamoDB Local.** Latency, transaction conflict rates, throttling
> behavior and billed usage on real DynamoDB have not been measured.

Keep the session list in a DynamoDB table if you don't want to run Redis for the pool:
no VPC, pay per request, no servers. A Lambda caller does not need to be in a VPC. The
costs: each borrow and return is an HTTPS request (slower than a Redis script), and one
pool has a throughput ceiling (see [Throughput](#throughput)).

```bash
pip install "agentcore-session-pool[aws,dynamodb]"   # boto3 >= 1.45
```

```python
from agentcore_session_pool import BotoRuntime, DynamoDBStore, SessionPool, load_config

cfg = load_config("config.yaml")
runtime = BotoRuntime.from_config(cfg.runtime)
store = DynamoDBStore.from_table("agentcore-session-pool", name="my-agent", region="ap-northeast-1")
pool = SessionPool(cfg, runtime, store=store)
```

## The table

Create it before use. For tests or a trial, call `store.create_tables()` once at deploy
time: it creates an on-demand table, waits until it is ready, and does nothing if the
table exists. It needs `dynamodb:CreateTable` (and `dynamodb:DescribeTable` for the
wait); processes that only borrow should not have those. For production, use Terraform:

```hcl
resource "aws_dynamodb_table" "session_pool" {
  name         = "agentcore-session-pool"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pool"
  range_key    = "sk"

  attribute {
    name = "pool"
    type = "S"
  }
  attribute {
    name = "sk"
    type = "S"
  }
  attribute {
    name = "state_at"
    type = "S"
  }

  # A borrow must find the most recently returned session with a strongly consistent
  # read, so this is an LSI, not a GSI (a GSI has no strongly consistent reads).
  local_secondary_index {
    name            = "by_state"
    range_key       = "state_at"
    projection_type = "ALL"
  }
}
```

One table holds any number of pools. Partition key `pool` is `<prefix>#<name>`.

## Constructor and `from_table`

```text
DynamoDBStore.from_table(
    table, *, name,
    region=None, endpoint_url=None, session=None,   # session: a boto3 Session
    timeout_s=0.5,           # connect and each answer
    max_connections=100,     # HTTP connections kept for reuse
    prefix="agentcore-session-pool",
    outage_pause_s=1.0,
)
DynamoDBStore(client, table, *, name, prefix=..., outage_pause_s=1.0)
```

- `from_table` retries a failed call once (botocore standard mode, 2 attempts in
  total). With botocore 1.45 or later the retry waits at most 25 ms; a throttled call up
  to a second. That is why the `[dynamodb]` extra requires boto3 1.45.
- `max_connections` connections are kept for reuse. botocore never makes a call wait
  for a connection: beyond the limit it opens one more and closes it afterwards. So
  returns never queue behind borrows, and there is no separate client for returns.
- **Your own client:** give it short timeouts and at most one retry. boto3's defaults
  wait 60 s to connect and 60 s to read.
- `prefix` may not contain `#`.

## Sharing and correctness

- **Processes with the same `name` on the same table share one pool**, as with Redis.
  `capacity` and `max_new_sessions_per_s` are totals across processes. Use one `name`
  per runtime endpoint.
- **No double lending.** Every change to a session is a conditional write that succeeds
  only if the session is still as it was read. Changes that move the session count
  (adding a session, confirming a stop, forgetting an idled-out session) are
  transactions that write the count too, so the count never exceeds `capacity`. Every
  read that decides something is strongly consistent. `[local]` 4 processes competing
  for 3 sessions, 100 borrow+return each: never held twice at once.
- `[local]` 6 processes killed at random with `kill -9` 31 times: the count matched the
  real number of sessions afterwards.

## IAM

Callers and keepers need `dynamodb:GetItem`, `dynamodb:Query`, `dynamodb:UpdateItem`,
`dynamodb:PutItem` and `dynamodb:DeleteItem` on the table and on
`table/<name>/index/*`. Transactions have no IAM action of their own; each action inside
is checked as `PutItem`, `UpdateItem` or `DeleteItem`
([DynamoDB docs](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis-iam.html))
`[AWS docs]`.

## Clocks

A DynamoDB condition cannot read the server's time. So the rate limit, leases and the
Keeper lead all use each machine's own clock (Redis and PostgreSQL use the server's
clock for the first and last).

- A clock difference of d seconds lets d × `max_new_sessions_per_s` extra new sessions
  start at one instant (at 20/s, 50 ms lets 1 more through), and moves the Keeper
  handover d seconds early or late.
- On AWS, Amazon Time Sync Service usually keeps clocks within about 1 ms
  `[AWS docs]`.
- **Keep every machine's clock synchronized.** A machine whose clock is d seconds fast
  writes the schedule d seconds ahead; others cannot start new sessions during those d
  seconds. This is capped at 60 s: a schedule more than 60 s ahead of a caller's clock
  is taken as a bad clock and restarted from now.

## Throughput

All of a pool's items share one partition key, which the LSI's strongly consistent
reads require. One partition key serves at most 1,000 write units and 3,000 read units
per second, and a table with an LSI is not split for heat
([DynamoDB docs](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-partition-key-design.html),
[AWS Database Blog](https://aws.amazon.com/blogs/database/part-3-scaling-dynamodb-how-partitions-hot-keys-and-split-for-heat-impact-performance/))
`[AWS docs]`.

Capacity used, measured on DynamoDB Local with `ReturnConsumedCapacity` `[local]`:

| Operation | Units |
| --- | --- |
| Borrow | 1 query (1 read unit) + 1 update (3 write units: 1 for the table, 2 for the LSI because its sort key changes) |
| Return | 3 write units |
| Renew | 3 write units |
| New session | 1 schedule read + 1 schedule write, then a transaction of 6 write units |
| Stop | 3 write units (mark stopping) + a 6-unit transaction when confirmed |

So one borrow + return is 6 write units, and one pool name handles about
1,000 ÷ 6 ≈ 160 borrow+return per second `[estimate]`. New sessions are capped by the
25/s account limit, so they add little. For more traffic, use Redis, or split traffic
across several `name`s (their `capacity` values together must stay under the account
quota).

## Cost

At US East (N. Virginia) on-demand prices (US$0.625 per million write units, US$0.125
per million read units, [pricing page](https://aws.amazon.com/dynamodb/pricing/),
checked 2026-12-17):

- One borrow + return (6 writes + 1 read) ≈ US$0.0000039; one million requests ≈ US$3.9
  `[estimate]`.
- Each process with traffic runs housekeeping at most every 5 s, at least 7 queries
  each (a query costs at least 1 read unit): about 3.6 million read units, about US$0.45,
  per month for a process that always has traffic `[estimate]`.
- Each poll by a waiting caller is 1 read unit.
- Tokyo Region prices were not checked.

## When DynamoDB fails

- **Unreachable** (connection errors, timeouts, 5xx): borrows start fresh sessions and
  returns are replayed on recovery, as with Redis. For the next `outage_pause_s` all calls
  fail at once, then one tries again.
- **Errors with an answer** (`AccessDeniedException`, missing table,
  `ValidationException`): no pause, but borrows still fall back to fresh sessions, a
  WARNING is logged, and `store_errors` counts them.
- **Throttled** (`ProvisionedThroughputExceededException`, `ThrottlingException`,
  `RequestLimitExceeded`, or transactions that keep conflicting): `StoreBusy`. Borrows
  wait under the pool's rules; counted in `store_busy`.
- **Transaction conflicts.** The count item is written when a session is added, its
  stop confirmed, or it is forgotten after idling out. Real DynamoDB cancels one of two
  transactions writing the same item at once (`TransactionConflict`) instead of queuing
  `[AWS docs]`. DynamoDB Local queues them, so this cannot be tested locally. The store
  retries with random backoff, up to 8 tries and about 0.25 s in total, then raises
  `StoreBusy`. Housekeeping skips a session that keeps conflicting until the next pass.
  **How often conflicts happen on real DynamoDB has not been measured.**

## Retries and their effects

botocore resends a request that got no reply.

- A registration sent again carries the same `ClientRequestToken` and gets the lease it
  already made.
- A stop confirmation or a forget sent again finds the item gone and does not change the
  count a second time.
- A borrow or a return sent again finds its own write already made: the item carries
  the new lease token (a random 63-bit number only that call knows) or, for a return,
  the same token and the same time. The call gets its answer as if sent once. A second
  return of the same lease at a later time is still `stale`.

## Other notes

- **`pool.state()` is not a snapshot of one instant.** It is one paged query; counts may
  be off by one or two while sessions change state. Use it for metrics only; lending and
  capacity never depend on it.
- **Prefork.** A store made by `from_table` makes a new client in a forked child on its
  first call. If you passed your own client, create the client and the store after the
  fork; otherwise the child raises `RuntimeError` on first use.

## Tested

Only on DynamoDB Local 3.3 `[local]`: the full shared store test suite, a randomized
comparison with the memory store, and multi-process tests (no double lending, one shared
rate, only one leading Keeper, a dead process's leases taken back). One borrow + return
on DynamoDB Local: p50 4.0 ms, p99 12 ms (500 runs).

**Not tested on real DynamoDB:** latency, transaction conflict frequency, throttling,
billed usage.
