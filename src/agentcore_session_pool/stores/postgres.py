"""PostgreSQL store: one pool of sessions for every process on the same database and pool name.

Each method is one SQL statement, run on a connection in autocommit mode: one transaction
and one round trip. The statements are in _postgres_sql, with what each row holds. A borrow
locks the session it takes FOR UPDATE SKIP LOCKED, so borrowers never wait for each other
and never take the same session; the count of sessions held lives in the
pool's row, which a registration updates with a condition PostgreSQL checks again on the
row's latest version (READ COMMITTED), so processes together stay within capacity.

Times are double precision: a Python float, digit for digit. The schedule of new sessions
and the keepers' lead go by the server's clock (clock_timestamp()) unless server_time is
False; leases go by the callers' clocks, as the SessionStore contract has it.

The tables are made by create_tables() or by the DDL in the README, never on the way:
the store only reads and writes rows.

psycopg sends nothing twice by itself. The store does, once, when a connection turns out
to be broken (a server restarted, a connection a NAT has forgotten): the statement may have
been applied. Every statement is safe to send again: sent again, it looks for what its
first copy did, by the lease token or the random mark that copy left on the rows it
changed, and answers with that rather than doing it twice (_postgres_sql). A call that
whose statement outlives its own deadline is not sent again: its connection is cut and
it fails.

No session-level state is set with SET (RDS Proxy would pin the connection for that):
timeouts go in the connection's startup packet, or on the role behind a proxy, and
statements are not prepared on the server unless asked (prepared=True).
"""

from __future__ import annotations

import random
import re
import secrets
import threading
import time
from collections.abc import Callable
from typing import Any, cast

from .._fork import reset_in_forked_child
from ..limits import Grant
from . import _postgres_conn
from ._postgres_conn import SERVER_ENDED, Lane, _Broken, _Late, startup
from ._postgres_sql import DDL, SCHEMA_VERSION, STATEMENTS
from .base import Lease, PoolState, ReapResult, ReleaseResult, StoreBusy, StoreUnavailable

_SCHEMA = "agentcore_session_pool"
_monotonic = time.monotonic  # what "try again in a moment" is timed by
_sleep = time.sleep

_CONTENDED = 4  # tries of a statement that waits too long for a lock or deadlocks,
_BACKOFF_S = 0.004  # waiting up to 4, 8, 16 ms between: 28 ms in all
_SLACK_S = 0.2  # a statement's deadline: timeout_s and this, so the server's timeout acts first
_ROUNDING_S = 1e-9  # as limits.Schedule
_RETURNS = frozenset({"release", "stopped"})  # statements that give a place back
_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,62}")

# SQLSTATE classes and codes that say the server is not there, or not able to work:
# connection exception, insufficient resources, operator intervention (shutdown),
# and a statement cancelled by statement_timeout.
_DOWN_CLASSES = ("08", "53", "57P")
_DOWN_CODES = frozenset({"57014"})
# Waited too long for a row lock (lock_timeout), serialization failure, deadlock.
_CONTENTION = frozenset({"55P03", "40001", "40P01"})


class PostgresStore:
    shared = True

    def __init__(
        self,
        pool: Any,
        name: str = "default",
        *,
        returns_pool: Any = None,
        schema: str = _SCHEMA,
        server_time: bool = True,
        retry_after_s: float = 1.0,
        timeout_s: float | None = None,
        prepared: bool = False,
    ) -> None:
        """pool: a psycopg_pool.ConnectionPool whose connections are in autocommit mode,
        used by this store alone (it tells "every connection in use" from "none can be
        made" by counting its own). Give its connections a statement_timeout and a
        lock_timeout; from_url() makes such a pool. In a process forked from the one that
        made it, make the pool and the store again: a store given its pool cannot.
        returns_pool: a second pool for the calls that give a place back (release,
        stopped), so that under load they never queue behind borrows for a connection.
        name: the pool of sessions. Processes with the same name on the same tables share
        its sessions, so use one name per runtime endpoint.
        schema: where the tables are (create_tables()).
        server_time: time new sessions and the keepers' lead by PostgreSQL's clock,
        which every caller shares, and not by each caller's own.
        retry_after_s: after PostgreSQL could not be reached, fail every call at once for
        this long, then let one call try again while the rest still fail at once.
        timeout_s: how long a call waits for a free connection (None: the pool's timeout),
        and how long its statement may then run: one still unanswered timeout_s plus
        _SLACK_S after it had its connection has that connection cut and fails, whatever
        holds the answer up (a frozen server, a proxy in a failover), which the server's
        statement_timeout cannot see. A call takes about 2 x timeout_s at worst; a
        statement sent again after its connection broke can add one more deadline.
        prepared: let psycopg prepare statements on the server after a few runs. Off by
        default: RDS Proxy pins a connection that prepares statements, and PgBouncer in
        transaction mode needs max_prepared_statements for them."""
        if not _NAME.fullmatch(schema):
            raise ValueError("schema must be a plain SQL name: letters, digits and _")
        quoted = f'"{schema}"'
        self._sql = {method: body.format(s=quoted) for method, body in STATEMENTS.items()}
        self._ddl = DDL.format(s=quoted)
        self._schema = schema
        self._name = name
        self._server_time = server_time
        self._retry_after_s = retry_after_s
        self._timeout_s = timeout_s
        waits = getattr(pool, "timeout", 30.0) if timeout_s is None else timeout_s
        self._statement_s = waits + _SLACK_S  # a statement's own deadline
        self._call_s = waits + self._statement_s  # after it, no retry is started
        self._prepare: bool | None = None if prepared else False
        self._try_again_at: float | None = None  # set while PostgreSQL is unreachable
        self._unreachable_because = ""
        self._set_pools(pool, returns_pool)
        self._make_pools: Callable[[], tuple[Any, Any]] | None = None
        self._left_behind: list[Any] = []  # a forked child's copies of the parent's pools
        self._inherited = False  # pools copied from the parent process, not made here
        self._fork_lock = threading.Lock()
        reset_in_forked_child(self)

    def _set_pools(self, pool: Any, returns_pool: Any) -> None:
        self._lane = Lane(pool)
        self._returns_lane = self._lane if returns_pool is None else Lane(returns_pool)

    def _reset_after_fork(self) -> None:
        """In a forked child: the pools are the parent's, their connections its sessions.
        They are kept, never used, closed or collected here (any of that could end the
        parent's sessions); from_url's store makes new ones on its first call."""
        self._fork_lock = threading.Lock()
        self._inherited = True
        self._lane.reset_after_fork()
        self._returns_lane.reset_after_fork()

    @classmethod
    def from_url(
        cls,
        url: str,
        name: str = "default",
        *,
        timeout_s: float = 0.5,
        max_connections: int = 20,
        schema: str = _SCHEMA,
        server_time: bool = True,
        retry_after_s: float = 1.0,
        prepared: bool = False,
        server_timeouts: bool | None = None,
    ) -> PostgresStore:
        """A store with connection pools of its own, e.g.
        from_url("postgresql://user@host:5432/app?sslmode=require", "my-agent").
        timeout_s: how long a call waits for a connection, and then how long its
        statement may run (with _SLACK_S) before its connection is cut and it fails: about
        2 x timeout_s at worst. A statement whose connection turns out to be broken is
        sent once more on a new one, if the call has time left.
        max_connections: open to PostgreSQL at once. A caller beyond it waits for one to
        come free, up to timeout_s. If none does, that call fails but the store does not
        count as unreachable: the process is busy, PostgreSQL is not down. A tenth as many
        more, at least 2, are kept for returns (see returns_pool).
        server_timeouts: also have the server cancel a statement after timeout_s
        (statement_timeout, and lock_timeout a fifth of it), set in the connection's
        startup `options`. `options` is not among the startup parameters RDS Proxy's
        documentation lists for PostgreSQL, so the default (None) sends them unless the
        host is an RDS Proxy endpoint; behind a proxy
        set them on the role instead (README). Settings the URL gives win over the store's,
        its `options` included.
        A process forked from this one (gunicorn --preload) makes pools of its own on its
        first call."""
        from psycopg_pool import ConnectionPool

        kwargs = startup(url, timeout_s, prepared, server_timeouts)

        def pool_of(size: int, label: str) -> Any:
            return ConnectionPool(
                url,
                kwargs=kwargs,
                min_size=1,
                max_size=size,
                timeout=timeout_s,
                # A pool that cannot connect gives up after this, so the next caller makes
                # it try at once rather than after a backoff grown long during an outage.
                reconnect_timeout=max(2.0, retry_after_s * 2),
                name=f"agentcore-session-pool-{label}",
                open=True,
            )

        def make() -> tuple[Any, Any]:
            return pool_of(max_connections, "borrows"), pool_of(
                max(2, max_connections // 10), "returns"
            )

        pool, returns_pool = make()
        store = cls(
            pool,
            name,
            returns_pool=returns_pool,
            schema=schema,
            server_time=server_time,
            retry_after_s=retry_after_s,
            timeout_s=timeout_s,
            prepared=prepared,
        )
        store._make_pools = make
        return store

    def create_tables(self) -> None:
        """Make the schema, tables and indexes if they are not there yet (safe to run any
        number of times, by many processes at once). Needs CREATE on the database; the
        README has the same DDL for those who run their own migrations."""
        self._own_pools()
        with self._lane.connection(self._timeout_s) as conn, conn.transaction():
            conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (self._schema,))
            conn.execute(self._ddl)

    def schema_version(self) -> int | None:
        """The newest version of the tables applied, None if there are none: for a
        deployment check. This release uses version SCHEMA_VERSION."""
        self._own_pools()
        query = f'SELECT max(version) FROM "{self._schema}".schema_version'
        with self._lane.connection(self._timeout_s) as conn:
            try:
                row = conn.execute(query).fetchone()
            except Exception as error:
                if getattr(error, "sqlstate", None) in ("42P01", "3F000"):  # no such table
                    return None
                raise
        return None if row is None else cast(int | None, row[0])

    def close(self) -> None:
        """Close the pools: for a store made by from_url, whose pools nothing else uses. In
        a forked child that has not made pools of its own, there is nothing to close: the
        parent's are left alone."""
        with self._fork_lock:
            if self._inherited:
                return
            self._lane.pool.close()
            if self._returns_lane is not self._lane:
                self._returns_lane.pool.close()

    # -- calls and their errors -----------------------------------------
    def _own_pools(self) -> None:
        if self._inherited and self._make_pools is not None:
            with self._fork_lock:  # one set of pools, however many threads get here
                if self._inherited:
                    self._left_behind += [self._lane.pool, self._returns_lane.pool]
                    self._set_pools(*self._make_pools())
                    self._inherited = False

    def _before(self) -> None:
        self._own_pools()
        if self._inherited and self._make_pools is None:
            raise RuntimeError(
                "PostgresStore: this process was forked after its connection pool was made, "
                "and would share the parent's connections. Make the pool and the store "
                "after the fork (or use from_url, which does)."
            )
        try_again_at = self._try_again_at
        if try_again_at is not None:  # unreachable when last tried
            now = _monotonic()
            if now < try_again_at:
                raise StoreUnavailable(f"postgres, a moment ago: {self._unreachable_because}")
            # This call finds out. Until it has its answer, the others still fail at once.
            self._try_again_at = now + self._retry_after_s

    def _run(self, method: str, **params: Any) -> list[tuple[Any, ...]]:
        """The statement's rows. Every way it can fail leaves as StoreUnavailable, or
        StoreBusy when PostgreSQL is up but could not take the call in time."""
        import psycopg

        self._before()
        ends = _postgres_conn._monotonic() + self._call_s  # the watchdog's clock
        lane = self._returns_lane if method in _RETURNS else self._lane
        # mark: what the statement leaves on the rows it changes, so that sent again it
        # finds them; again: it is being sent again.
        params = {"pool": self._name, "mark": secrets.randbits(63), "again": False, **params}
        try:
            rows = self._execute(lane, self._sql[method], params, ends)
        except StoreBusy:  # an answer, of a kind: no pause
            self._try_again_at = None
            raise
        except StoreUnavailable as error:  # no connection could be made
            self._pause(str(error))
            raise
        except (psycopg.Error, _Broken, _Late) as error:
            cause = error if isinstance(error, psycopg.Error) else error.__cause__
            gone = not isinstance(error, psycopg.Error) or _down(cause)
            if gone:
                self._pause(str(error))
            else:  # it answered: nothing to wait out
                self._try_again_at = None
            raise StoreUnavailable(f"postgres: {error}") from cause
        self._try_again_at = None
        return rows

    def _pause(self, because: str) -> None:
        self._unreachable_because = because
        self._try_again_at = _monotonic() + self._retry_after_s

    def _execute(
        self, lane: Lane, statement: str, params: dict[str, Any], ends: float
    ) -> list[tuple[Any, ...]]:
        """Sent again once, marked so, if its connection broke under it: every statement
        finds what its first copy did (the statements' docstring). Neither that nor a
        retry after contention starts once the call's time (ends) is up: a connection
        broken with no time left reads as unreachable, contention as busy."""
        import psycopg

        contended, wait_s = 0, self._timeout_s
        while True:
            try:
                return lane.run(statement, params, self._prepare, wait_s, self._statement_s)
            except _Broken as error:
                if params["again"] or self._time_left(ends) <= 0:
                    raise
                params = {**params, "again": True}
                if getattr(error.__cause__, "sqlstate", None) in SERVER_ENDED:
                    lane.drain()
            except psycopg.Error as error:
                if getattr(error, "sqlstate", None) not in _CONTENTION:
                    raise
                contended += 1
                if contended == _CONTENDED:
                    raise StoreBusy(f"postgres: {error}") from error
                _sleep(random.uniform(0, _BACKOFF_S * 2 ** (contended - 1)))  # full jitter
                if self._time_left(ends) <= 0:
                    raise StoreBusy(f"postgres: no time left to try again: {error}") from error
            left = self._time_left(ends)
            wait_s = left if self._timeout_s is None else min(left, self._timeout_s)

    @staticmethod
    def _time_left(ends: float) -> float:
        return ends - _postgres_conn._monotonic()

    # -- contract -------------------------------------------------------
    def acquire(
        self, owner: str, now: float, lease_ttl_s: float, idle_cutoff: float, age_cutoff: float
    ) -> Lease | None:
        expires = now + lease_ttl_s
        while True:  # each pass sets aside one session found too old, if it finds no other
            token = secrets.randbits(63)
            rows = self._run(
                "acquire", owner=owner, token=token, ends=expires, idle=idle_cutoff, age=age_cutoff
            )
            if not rows:
                return None  # nothing lendable
            [(session, state)] = rows
            if state == "L":
                return Lease(session, token, owner, expires, True)

    def register(
        self, session_id: str, owner: str, now: float, lease_ttl_s: float, capacity: int
    ) -> Lease | None:
        return self._register(session_id, owner, now, now + lease_ttl_s, capacity)

    def _register(
        self,
        session_id: str,
        owner: str,
        now: float,
        expires: float,
        capacity: int,
        token: int | None = None,
    ) -> Lease | None:
        import psycopg

        token = secrets.randbits(63) if token is None else token
        try:
            rows = self._run(
                "register",
                session=session_id,
                owner=owner,
                now=now,
                ends=expires,
                capacity=capacity,
                token=token,
            )
        except StoreUnavailable as error:
            if isinstance(error.__cause__, psycopg.errors.UniqueViolation):
                return None  # registered by another call at the same moment
            raise
        return Lease(session_id, token, owner, expires, False) if rows else None

    def renew(self, lease: Lease, now: float, lease_ttl_s: float) -> bool:
        params = {"session": lease.session_id, "token": lease.token, "ends": now + lease_ttl_s}
        return bool(self._run("renew", **params))

    def release(self, lease: Lease, now: float, retire: bool = False) -> ReleaseResult:
        rows = self._run(
            "release", session=lease.session_id, token=lease.token, now=now, retire=retire
        )
        if not rows:
            return "stale"
        return "freed" if rows[0][0] == "F" else "retired"

    def pop_draining(self, now: float, idle_cutoff: float, age_cutoff: float) -> str | None:
        rows = self._run("pop_draining", now=now, idle=idle_cutoff, age=age_cutoff)
        return cast(str, rows[0][0]) if rows else None

    def stopped(self, session_id: str) -> None:
        self._run("stopped", session=session_id)

    def stops_due(self, now: float, retry_after_s: float) -> list[str]:
        return [row[0] for row in self._run("stops_due", now=now, retry=retry_after_s)]

    def lease_due(
        self,
        owner: str,
        now: float,
        lease_ttl_s: float,
        idle_cutoff: float,
        age_cutoff: float,
        due_cutoff: float,
        keep: int,
    ) -> list[Lease]:
        expires, keep = now + lease_ttl_s, max(0, keep)
        rows = self._run(
            "lease_due",
            owner=owner,
            ends=expires,
            idle=idle_cutoff,
            age=age_cutoff,
            due=due_cutoff,
            keep=keep,
            tokens=[secrets.randbits(63) for _ in range(keep)],
        )
        return [Lease(session, token, owner, expires, True) for session, token in rows]

    def reap(self, now: float, idle_timeout_s: float) -> ReapResult:
        out = ReapResult()
        for state, session in self._run("reap", now=now, idle=idle_timeout_s):
            {"L": out.expired_leases, "S": out.stops_abandoned}.get(state, out.idle_gone).append(
                session
            )
        return out

    def mark_recreated(self, session_id: str, now: float) -> None:
        self._run("mark_recreated", session=session_id, now=now)

    def flush(self, now: float) -> list[str]:
        return [session for session, state in self._run("flush", now=now) if state == "S"]

    def take_grant(self, now: float, interval_s: float, tolerance_s: float) -> Grant | None:
        return self._grant(now, interval_s, tolerance_s, book=False)

    def book_grant(self, now: float, interval_s: float, tolerance_s: float) -> Grant:
        grant = self._grant(now, interval_s, tolerance_s, book=True)
        assert grant is not None  # a booking always gets one
        return grant

    def _grant(self, now: float, interval_s: float, tolerance_s: float, book: bool) -> Grant | None:
        # A schedule's count starts at the time in microseconds, not at zero: one made
        # again after its row was lost starts above every number the old one gave out, so
        # a grant from before cannot pass for one of its own.
        rows = self._run(
            "grant",
            now=now,
            server_time=self._server_time,
            interval=interval_s,
            tolerance=tolerance_s,
            book=book,
            first_seq=time.time_ns() // 1000,
        )
        if not rows:
            return None
        [(slot, seq, clock)] = rows
        wait = slot - tolerance_s - clock
        return Grant(wait if wait > _ROUNDING_S else 0.0, slot, seq)

    def return_grant(self, grant: Grant) -> None:
        self._run("return_grant", slot=grant.slot, seq=grant.seq)

    def snapshot(self, idle_cutoff: float, age_cutoff: float) -> PoolState:
        [(free, draining, leased, stopping)] = self._run(
            "snapshot", idle=idle_cutoff, age=age_cutoff
        )
        return PoolState(free, draining, leased, stopping)

    def lead(self, holder: str, now: float, ttl_s: float) -> bool:
        rows = self._run("lead", holder=holder, now=now, ttl=ttl_s, server_time=self._server_time)
        return bool(rows)

    def resign(self, holder: str) -> None:
        self._run("resign", holder=holder)


def _down(error: BaseException | None) -> bool:
    """Whether an error says PostgreSQL is out of reach or not able to work, so the store
    stops trying for a moment, rather than an answer such as "permission denied"."""
    import psycopg

    code = getattr(error, "sqlstate", None)
    if code is None:  # no answer from the server at all: a connection that failed
        return isinstance(error, (psycopg.OperationalError, psycopg.InterfaceError))
    return code in _DOWN_CODES or code.startswith(_DOWN_CLASSES)


__all__ = ["SCHEMA_VERSION", "PostgresStore"]
