# Sharing a pool through PostgreSQL

Evidence labels are explained in the [README](../../README.md#evidence-labels).

> **Tested only on a local PostgreSQL 17.** RDS, Aurora, RDS Proxy and PgBouncer have not
> been tested, and cloud latency has not been measured.

If you already run PostgreSQL (RDS, Aurora) and don't want to run Redis or DynamoDB for
the pool, keep the session list there.

```bash
pip install "agentcore-session-pool[aws,postgres]" "psycopg[binary]"
```

`[postgres]` installs only `psycopg` and `psycopg-pool` and leaves libpq to your
application, as psycopg's documentation recommends for libraries. Lambda and most
containers use `psycopg[binary]` (libpq bundled). With a system libpq, plain `psycopg` or
`psycopg[c]` also work.

```python
import os

from agentcore_session_pool import BotoRuntime, PostgresStore, SessionPool, load_config

cfg = load_config("config.yaml")
runtime = BotoRuntime.from_config(cfg.runtime)
store = PostgresStore.from_url(os.environ["POOL_DATABASE_URL"], name="my-agent")
pool = SessionPool(cfg, runtime, store=store)
```

## The tables

The store only reads and writes rows; it never runs DDL on the borrow path. Create the
tables once: call `store.create_tables()` (safe to run again, and from many processes at
once; needs `CREATE` on the database), or put this DDL in your own migrations. The
default schema is `agentcore_session_pool`; `from_url(..., schema="...")` changes it.

```sql
CREATE SCHEMA IF NOT EXISTS agentcore_session_pool;

CREATE TABLE IF NOT EXISTS agentcore_session_pool.sessions (
    pool        text             NOT NULL,
    session     text             NOT NULL,
    state       text             NOT NULL CHECK (state IN ('F', 'A', 'L', 'S')),
    created     double precision NOT NULL,
    used        double precision NOT NULL,
    token       bigint           NOT NULL,
    owner       text,
    lease_ends  double precision,
    stop_tried  double precision,
    doomed      boolean          NOT NULL DEFAULT false,
    PRIMARY KEY (pool, session)
);
-- Borrowing (the latest free first), draining (the oldest), idling out
CREATE INDEX IF NOT EXISTS sessions_by_use ON agentcore_session_pool.sessions (pool, state, used);
-- Leases running out
CREATE INDEX IF NOT EXISTS sessions_leased ON agentcore_session_pool.sessions (pool, lease_ends)
    WHERE state = 'L';

CREATE TABLE IF NOT EXISTS agentcore_session_pool.pools (
    pool       text             PRIMARY KEY,
    held       integer          NOT NULL DEFAULT 0,
    next_slot  double precision,
    last_slot  double precision,
    seq        bigint,
    grant_mark bigint,
    leader     text,
    lead_ends  double precision
);

CREATE TABLE IF NOT EXISTS agentcore_session_pool.schema_version (
    version     integer     PRIMARY KEY,
    applied_at  timestamptz NOT NULL DEFAULT now()
);
INSERT INTO agentcore_session_pool.schema_version (version) VALUES (1) ON CONFLICT DO NOTHING;
```

`schema_version` records the table version (1 for now) for future upgrades.
`store.schema_version()` returns it, or `None` if there are no tables: useful as a
deployment check.

## Permissions

At run time the role needs only: `USAGE` on the schema; `SELECT`, `INSERT`, `UPDATE`,
`DELETE` on `sessions` and `pools`; `SELECT` on `schema_version`. This was tested with a
role that has only these `[local]`. `create_tables()` also needs to create the schema and
tables; a database administrator can run the DDL above instead.

## Constructor and `from_url`

```text
PostgresStore.from_url(
    url, *, name,
    timeout_s=0.5,           # wait for a connection; then the statement's own deadline
    max_connections=20,      # connections for borrows
    schema="agentcore_session_pool",
    server_time=True,
    outage_pause_s=1.0,
    prepared=False,
    server_timeouts=None,    # None: on, unless the host is an RDS Proxy endpoint
)
PostgresStore(connection_pool, *, name, returns_connection_pool=None, schema=...,
              server_time=True, outage_pause_s=1.0, timeout_s=None, prepared=False)
```

`schema` must be a plain SQL name (letters, digits, `_`).

### Connections

- `from_url` opens two psycopg connection pools: up to `max_connections` for borrows,
  and up to `max(2, max_connections // 10)` for returns (`release`, `stopped`), so returns
  never queue behind borrows under load.
- When all connections are in use, a call waits up to `timeout_s`. If none comes free,
  that is `StoreBusy`: the borrow waits under the pool's rules and does not start a new
  session.
- The pools start with one connection and grow one at a time. Requests that arrive while
  they grow also count as busy. Only a failed connection attempt, or a pool with no
  connection at all, counts as unreachable. `[local]` 300 requests at once, 50 ms per
  connect: all 300 borrowed, none counted as unreachable.
- Each process opens up to `max_connections` plus the return connections. Times the
  number of processes, that must stay under the database's `max_connections` (or RDS
  Proxy's limit).
- **Your own pool:** its connections must be in autocommit mode with `statement_timeout`
  and `lock_timeout` set, and only the store may use it (the store tells "all in use"
  from "can't connect" by counting its own connections). If you leave `timeout_s` out,
  the pool's `timeout` applies (psycopg_pool's default is 30 s); set it explicitly.

## Sharing and correctness

- **Processes with the same `name` in the same database and schema share one pool.**
  `capacity` and `max_new_sessions_per_s` are totals across processes. Use one `name` per
  runtime endpoint. One set of tables holds any number of pools.
- **No double lending.** Each operation is one SQL statement, one transaction, one round
  trip (READ COMMITTED). A borrow locks the session it takes with `FOR UPDATE SKIP
  LOCKED`: borrowers never wait for each other and never take the same session. The
  session count lives in the pool's row (`held`); adding a session is a conditional
  update that PostgreSQL re-checks on the row's latest version after waiting for its
  lock, so processes together stay within `capacity`.
- `[local]` 4 processes, 3 sessions, 300 borrow+return each: never held twice at once.
  6 processes adding and stopping sessions: `capacity` 3 never exceeded. 8 and 32
  threads borrowing the same number of free sessions at once: each got one, no
  duplicates.

## Clocks

The rate limit and the Keeper lead use PostgreSQL's clock (`clock_timestamp()`). Leases
use each machine's clock; keep machine clocks well within `lease_ttl_s`. If the database
doesn't allow it, `server_time=False` uses each machine's clock. Times are stored as
`double precision`, exactly a Python float.

## When PostgreSQL fails

- **Unreachable** (connection errors, server shutdown or restart, `statement_timeout`,
  insufficient resources): borrows start fresh sessions, returns are replayed on
  recovery, and for `outage_pause_s` (1 s) all calls fail at once before one tries again.
- **A connection that breaks mid-statement** (server restart, an idle connection a NAT
  has forgotten) is replaced and the statement is sent once more. On a server shutdown or
  restart (`AdminShutdown` and similar), the store also replaces the pool's other
  connections; a single broken connection does not affect the others.
- **Errors with an answer** (permission denied, missing table, read-only replica): no
  pause, but borrows fall back to fresh sessions, a WARNING is logged, `store_errors`
  counts them.
- **Lock timeouts, deadlocks, serialization failures** are retried with random backoff,
  up to 4 tries and about 28 ms in total, then `StoreBusy`.
- `[local]` PostgreSQL restarted (`docker restart`, about 0.3 s): for about 1.5 s borrows
  got fresh sessions (5 of 5), then reuse resumed, and sessions returned meanwhile all came
  back to the pool.

### A database that hangs

Each call takes at most about 2 × `timeout_s` + 0.2 s. `statement_timeout` is timed by
the server, so it cannot help when the whole server freezes (VM paused, storage stuck),
or when RDS Proxy holds a query during a failover (up to `ConnectionBorrowTimeout`,
2 minutes by default `[AWS docs]`). TCP still answers then, so `tcp_user_timeout` does not
fire either. So the store keeps its own deadline: waiting for a connection takes at most
`timeout_s` (then busy), and once it has one, the statement gets `timeout_s` + 0.2 s. If
no answer comes by then, a watchdog thread shuts down that connection's socket; the
call fails at once, counts as unreachable, and the connection is replaced. Only a
statement that used its own full time counts as unreachable; time spent waiting for a
connection does not. Such a call is not sent again, since it may have run.

`[local]` `docker pause` with 30 threads borrowing and returning: the slowest call took
0.73 s.

### A network that drops packets

`from_url` sets `tcp_user_timeout` (2 × `timeout_s`, at least 1 s) and TCP keepalives on
its connections. On Linux (Lambda included) a connection then fails once sent data has
gone unacknowledged that long. macOS does not support `tcp_user_timeout`; there the
connection waits for TCP to give up. **Not tested.**

## Retries and their effects

psycopg never resends. The store resends once, only when a connection broke, and every
statement is safe to send twice: the second copy finds what the first did and answers
the same way.

- Borrow (`acquire`), add (`register`) and keep-warm borrow (`lease_due`) match the lease
  token made in Python and return the session the first copy took.
- Return, reaping expired leases, `flush`, `pop_draining`, `stops_due`: the first copy
  leaves a random mark on the rows it changed (in the `token` column, unused while a row
  is not leased); the second copy finds it and gives the same answer (a return still
  answers `freed` or `retired`, not `stale`).
- Rate-limit grants (`take_grant`, `book_grant`): the pool row records the last grant's
  mark (`grant_mark`); the resend gets the same grant.
- `renew`, `stopped`, `return_grant`, `mark_recreated`, `lead`, `resign`, `state` give the
  same result if run twice.
- Exceptions: a session deleted for idling out is not listed again on resend, so the pool
  undercounts `idle_expired` / `stops_abandoned` once. If another process took a grant in
  between, the resend takes a new one (one new-session slot wasted). If the first copy is
  still running on the server when the resend arrives, the resend cannot see it and may
  borrow a second session; that one is stopped when its lease runs out.
- Each of these is tested by losing the reply after every statement.

## RDS Proxy and PgBouncer

**Not tested.** Neither actual connections through them, nor pinning, nor failover, nor a
short `ConnectionBorrowTimeout`.

- From Lambda, connect to RDS through RDS Proxy. The store does not change session state
  with `SET` (RDS Proxy pins the connection for that,
  [RDS Proxy docs](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/rds-proxy-pinning.html)),
  and uses no sequences, advisory locks (except in `create_tables()`) or temporary tables.
- The server-side timeouts normally go in the connection's startup `options`. RDS Proxy's
  documentation lists the PostgreSQL startup parameters it accepts, and `options` is not
  one of them ([RDS Proxy docs](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/rds-proxy-connecting.html));
  what happens when it is sent is not documented. So with `server_timeouts=None` (the
  default), `from_url` does not send `options` to an RDS Proxy endpoint
  (`*.proxy-*.rds.amazonaws.com`). If you reach a proxy through a custom domain name, pass
  `server_timeouts=False`. Then set the timeouts on the database role:

  ```sql
  ALTER ROLE pool_app SET statement_timeout = '500ms';   -- timeout_s
  ALTER ROLE pool_app SET lock_timeout = '100ms';        -- a fifth of timeout_s
  ALTER ROLE pool_app SET idle_in_transaction_session_timeout = '5s';
  ```

- Don't use RDS Proxy's `InitQuery` for this: the AWS CDK documentation says it is not
  supported for PostgreSQL. Without server-side timeouts, the store's own deadline still
  ends each call within about 2 × `timeout_s`.
- **Set `ConnectionBorrowTimeout` short** (for example 1 s): during a failover, queries
  wait that long for a connection; the default is 2 minutes.
- Statements are not prepared on the server by default (`prepared=False`), to avoid
  pinning. `[local]` Prepared or not, borrow+return latency was the same (p50 0.78 vs
  0.86 ms).
- Every store statement is its own transaction, so PgBouncer in transaction mode works.
  PgBouncer accepts only the startup parameters it knows (see `ignore_startup_parameters`
  in its docs) and may reject `options`; use `server_timeouts=False` and `ALTER ROLE`
  there too.

## Throughput

One borrow + return is two statements, each updating one session row. The pool row is
written only when a session is added, a grant is taken, a stop is confirmed, a session
idles out, or the Keeper lead changes, all capped by the 25/s new-session limit.
`[local]` About 3,300 borrow+return per second with 8 threads; p50 0.78 ms, p99 1.07 ms
per borrow+return. The real ceiling depends on the database and **has not been
measured**.

## Prefork

A store made by `from_url` makes new connection pools in a forked child on its first
call; the parent's connections stay with the parent (psycopg does not close them in the
child). If you passed your own pool, create the pool and the store after the fork; a
store created before the fork raises `RuntimeError` on the child's first call instead of
silently using the parent's connections. `store.close()` in a child does not close the
parent's pools.

## Tested

Only on a local PostgreSQL 17.12 `[local]`: the full shared store test suite, a
randomized comparison with the memory store, multi-process tests (no double lending,
`capacity` never exceeded, one shared rate, one leading Keeper, a dead process's leases
taken back), a chaos test killing 6 processes with `kill -9` 84 times (afterwards the
count matched the real sessions, no double lending, never above `capacity`), and 32
threads running every operation for 60 s while `pg_terminate_backend` ran 8,140 times
(no double lending, count always correct).

## Secrets

Read a URL with a password from an environment variable or Secrets Manager, never from
code or the config file. In production add `sslmode=require` (or `verify-full`).
