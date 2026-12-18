# Sharing a pool through Redis

Evidence labels are explained in the [README](../../README.md#evidence-labels).

Without a store argument, the pool lives in one process. To let several machines,
workers or Lambda execution environments share the same sessions, keep the session list
in Redis.

```bash
pip install "agentcore-session-pool[aws,redis]"
```

```python
import os

from agentcore_session_pool import BotoRuntime, RedisStore, SessionPool, load_config

cfg = load_config("config.yaml")
runtime = BotoRuntime.from_config(cfg.runtime)
store = RedisStore.from_url(os.environ["POOL_REDIS_URL"], name="my-agent")
pool = SessionPool(cfg, runtime, store=store)
```

## Sharing

- **Processes with the same `name` on the same Redis share one pool.** `capacity` and
  `max_new_sessions_per_s` become limits for all processes together. Use one `name` per
  runtime endpoint.
- **No double lending.** Each store operation is one Lua script, which Redis runs to the
  end before serving anyone else. When a holder dies, any process takes the session back
  and stops it after its lease runs out.
- **Keep-warm.** Every process may start a `Keeper`; only one leads at a time. The lead
  is kept in Redis and timed by Redis's clock ([keep-warm.md](../keep-warm.md)).

## `from_url` and the constructor

```text
RedisStore.from_url(
    url, *, name,
    timeout_s=0.5,          # connect, each reply, and waiting for a free connection
    max_connections=100,    # connections for borrows
    prefix="agentcore-session-pool",
    server_time=True,
    outage_pause_s=1.0,
)
RedisStore(client, *, name, returns_client=None, prefix=..., server_time=True, outage_pause_s=1.0)
```

- **Connections.** `from_url` opens at most `max_connections` connections. A caller
  beyond that waits up to `timeout_s` for one. If none comes free, that borrow waits
  under the pool's rules (as for a full pool): it does not start a new session, and Redis
  is not treated as down. A store of your own raises `StoreBusy` in that case.
- **Connections for returns.** `from_url` keeps another `max(2, max_connections // 10)`
  connections only for returns (`release`, `stopped`). A return is what frees a session
  for waiting callers, so it must not queue behind borrows. `[local]` With 4 connections
  and Redis slowed by 10 ms, 200 threads for 5 s: successful borrows went from 200 to
  550, and returns that could not get a connection from 80 to 0. With your own clients,
  pass `RedisStore(client, name=..., returns_client=...)`.
- **Your own client.** Give it short timeouts and at most one retry. `[local]` With
  redis-py 8.2.1, `redis.Redis(host=...)` with default settings took 3.8 s to give up on
  a server that was down.
- Call `store.close()` to close the connections of a store made by `from_url`.

## When Redis fails

- **Unreachable:** borrows start fresh sessions (cold starts) instead of raising. A call
  that fails is sent once more at once, so the first request to hit an outage waits at
  most about 1 s (2 × `timeout_s`). For the next `outage_pause_s` (1 s) all calls fail at
  once; then one call tries again while the others keep failing fast.
- **Returns during an outage are kept** and replayed when Redis answers again
  ([how-it-works.md](../how-it-works.md#when-the-store-fails)).
- **Errors with a reply** (`WRONGTYPE`, `NOPERM`, `READONLY`, `MOVED`) are also handled as
  `StoreUnavailable`, but do not start the pause.
- A `RedisCluster` client that finds no node raises `RedisClusterException`, which is
  not a `RedisError`; the store catches it too.

`[local]` A Lambda-like caller after a freeze: a connection closed by Redis reconnected
in about 2 ms; a connection silently dropped by a NAT timed out after 0.5 s and the
resend succeeded. Both borrowed the same session as before and counted no store error.

## Clocks

The new-session rate limit and the Keeper lead use Redis's clock (`TIME` inside the
script), so machine clock differences do not matter for them. Leases use each machine's
own clock: keep machine clocks well within `lease_ttl_s` of each other (NTP is enough).

If your Redis does not let scripts read the time, pass `server_time=False`. Each machine
then uses its own clock: a clock difference of d seconds lets d × rate extra new
sessions start at one instant (at 20/s, 50 ms lets 1 more through) `[local]`, and moves
the Keeper handover d seconds early or late.

## Redis settings

- **Eviction.** No key has an expiry. Use `maxmemory-policy` `noeviction` or a
  `volatile-*` policy. An `allkeys-*` policy may evict some of a pool's keys and not
  others, leaving sessions that are never lent and never leave.
- **Data loss.** After a Redis restart or `FLUSH`, the rate-limit schedule restarts from
  a number based on the current time, so a grant issued before cannot match. Lease
  tokens have no such protection; they can only match if just the `meta` key was evicted,
  which the eviction rule above prevents.
- **Clusters.** A pool's nine keys share one hash tag
  (`<prefix>:{<name>}:<part>`), so they live in one slot. `from_url` makes a plain client:
  fine for a standalone server, primary/replica, and a one-shard cluster. For a cluster
  with several shards, build a redis-py `RedisCluster` yourself and pass it to
  `RedisStore(client, name=...)`. A plain client talking to another shard gets `MOVED`.
- `name` and `prefix` may not contain `{` or `}`.
- **Secrets.** Read a URL with a password from an environment variable or Secrets
  Manager, never from code or the config file. Use `rediss://` (TLS) in production.

## Retries and their effects

A client that gets no reply sends the command again, so a script may run twice:

- A registration sent again gets the lease it already made.
- A borrow sent again lends one extra session to nobody. It is taken back and stopped
  when that lease runs out. This cost is accepted; there is no nonce.
- Other operations sent twice lose at most one reply; `stops_due` or lease expiry makes
  up for it.

## Tested

- Redis 7.4: standalone, cluster mode, and a one-node cluster through a `RedisCluster`
  client pass the full shared store test suite `[local]`. A randomized test compares
  every step with the memory store.
- `[local]` One borrow + return: p50 0.43 ms, p99 0.54 ms; about 6,000 borrow+return per
  second with 8 threads. The ceiling was not measured. A script takes about 18 µs inside
  Redis.
- **Not tested:** clusters with several shards, Amazon ElastiCache, Amazon MemoryDB,
  Valkey.
