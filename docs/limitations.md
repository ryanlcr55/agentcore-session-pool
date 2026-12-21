# Limitations

What the pool does not do, and what has not been tested yet.

## Design

- **Stateless agents only.** Requests from different users take turns on the same
  microVM. Your agent must not keep any user's data in memory or on disk between
  requests. In a regulated industry, check that this is acceptable first.
- **Different user identities on one session have not been tested** (JWT,
  `runtimeUserId`). For a runtime with user-level authorization, this decides whether
  the pool can be used at all.
- **The memory store is per process.** `capacity` and `max_new_sessions_per_s` then
  apply to each process separately; all instances together must stay under the account
  quota and 25 new sessions per second. On AWS Lambda each execution environment would
  hold at most one session, so use a shared store there.
- **The rate limit counts only sessions the pool starts itself.** If a lent session was
  in fact already reclaimed (false-warm), AWS starts a new microVM that the limit does
  not see.
- **Prefork servers** (gunicorn `--preload`): a forked child starts with an empty pool;
  sessions from before the fork stay with the parent. Start `Keeper`, `EmfReporter` and
  OpenTelemetry after the fork.
- **The async API is a thread wrapper**, not native async: each waiting call holds a
  thread.

## Not tested yet

- The DynamoDB store has run only on DynamoDB Local, and the PostgreSQL store only on a
  local PostgreSQL 17. Neither has run on AWS.
- Redis: multi-shard clusters, ElastiCache, MemoryDB and Valkey.
- The keep-warm Lambda example has not been deployed to AWS.
- The cost of a session that stays idle for more than 2 minutes has not been measured.
- The README's benchmark used another implementation of the same runtime interface, not
  `BotoRuntime`. `BotoRuntime` itself was checked against a real runtime: reading
  timeouts, ping, stop, borrow/return, `flush`, and a `Keeper` tick.
