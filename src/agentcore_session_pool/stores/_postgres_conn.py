"""Connections for a PostgresStore: the pools it draws them from, how it tells a busy pool
from an unreachable server, and the deadline every statement must keep.

statement_timeout is kept by the server, so it does nothing when the server cannot run its
timer (a frozen host) or when something between holds the query (RDS Proxy during a
failover holds it up to its ConnectionBorrowTimeout, and its documentation does not say
it passes a cancel request on). The store keeps a deadline of its own for each statement,
counted from when it has its connection: past it, a watchdog thread shuts the connection's
socket down. The waiting psycopg call then sees the connection end and returns at once;
the connection is closed, so its pool replaces it.

The watchdog shuts down a duplicate of the socket's descriptor, made when the statement
starts (the descriptor is valid then) and closed when it ends: libpq may close its own
descriptor at any moment, and its number be reused by another file, but the duplicate
stays ours. Shutting down, not closing, leaves psycopg's descriptor for psycopg to close;
nothing of psycopg's own is touched from the watchdog's thread.
"""

from __future__ import annotations

import heapq
import itertools
import os
import socket
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from typing import Any

from .._fork import reset_in_forked_child
from .base import StoreBusy, StoreUnavailable

_monotonic = time.monotonic


class _Broken(Exception):
    """The connection was lost under a statement: it may or may not have been applied."""


class _Late(Exception):
    """No answer before the deadline: the connection was cut. It may have been applied."""


class _Watch:
    __slots__ = ("done", "fd", "fired")

    def __init__(self, fd: int | None) -> None:
        self.fd, self.done, self.fired = fd, False, False


class _Watchdog:
    """One thread for every store in the process: it cuts the connections of statements
    that are still running at their deadline."""

    def __init__(self) -> None:
        self._reset_after_fork()
        reset_in_forked_child(self)

    def _reset_after_fork(self) -> None:
        self._cond = threading.Condition(threading.Lock())
        self._heap: list[tuple[float, int, _Watch]] = []
        self._order = itertools.count()
        self._thread: threading.Thread | None = None

    def watch(self, fd: int | None, deadline: float) -> _Watch:
        """Cut fd at deadline unless done() comes first. StoreBusy if the watchdog cannot
        start: this process is out of threads, nothing was sent, and the next call tries
        again. (Running the call without a deadline instead could hang it for as long
        as PostgreSQL is stuck.)"""
        watch = _Watch(fd)
        with self._cond:
            if self._thread is None:
                thread = threading.Thread(
                    target=self._run, name="agentcore-session-pool-deadlines", daemon=True
                )
                try:
                    thread.start()
                except RuntimeError as error:
                    raise StoreBusy(f"postgres: no thread to keep deadlines: {error}") from error
                self._thread = thread
            heapq.heappush(self._heap, (deadline, next(self._order), watch))
            if self._heap[0][2] is watch:  # sooner than whatever it waits for now
                self._cond.notify()
        return watch

    def done(self, watch: _Watch) -> bool:
        """The statement is over: True if its connection was cut first. After this the
        watchdog no longer touches watch.fd."""
        with self._cond:
            watch.done = True
            return watch.fired

    def _run(self) -> None:
        with self._cond:
            while True:
                while self._heap and self._heap[0][2].done:
                    heapq.heappop(self._heap)
                if not self._heap:
                    self._cond.wait()
                    continue
                wait = self._heap[0][0] - _monotonic()
                if wait > 0:
                    self._cond.wait(wait)
                    continue
                _, _, watch = heapq.heappop(self._heap)
                watch.fired = True
                if watch.fd is not None:
                    cut(watch.fd)


def cut(fd: int) -> None:
    """Shut the socket down for both directions, leaving the descriptor open."""
    try:
        sock = socket.socket(fileno=fd)
    except OSError:  # not a socket any more
        return
    try:
        with suppress(OSError):
            sock.shutdown(socket.SHUT_RDWR)
    finally:
        sock.detach()  # the descriptor stays: closed by whoever made it


def _dup(conn: Any) -> int | None:
    """A descriptor of the connection's socket of our own; None if it has none (closed
    already, and the statement will find out by itself)."""
    try:
        return os.dup(conn.pgconn.socket)
    except Exception:
        return None


WATCHDOG = _Watchdog()


class Lane:
    """A connection pool, and how many of its connections this store has out right now:
    a caller who found none free learns from it whether PostgreSQL is out of reach or the
    connections are all in use (or still being opened)."""

    def __init__(self, pool: Any) -> None:
        self.pool = pool
        self.out = 0
        self.errors_seen = 0
        self._lock = threading.Lock()
        self._drained_at = -1e9

    @contextmanager
    def connection(self, timeout: float | None) -> Iterator[Any]:
        from psycopg_pool import PoolTimeout

        try:
            conn = self.pool.getconn(timeout)
        except PoolTimeout as error:
            raise self._no_connection(error) from error
        with self._lock:
            self.out += 1
            self.errors_seen = self._stats().get("connections_errors", 0)
        try:
            yield conn
        finally:
            with self._lock:
                self.out -= 1
            self.pool.putconn(conn)

    def _stats(self) -> dict[str, int]:
        return dict(self.pool.get_stats())

    def _no_connection(self, error: BaseException) -> StoreUnavailable:
        """Unreachable when the attempts to connect failed since a connection was last
        handed out, or when the pool has no connection at all, in use or idle. Otherwise
        the connections there are all in use: a pool grows one connection at a time, so
        callers arriving together wait for it to catch up. That is busy, not down."""
        stats = self._stats()
        with self._lock:
            errors = stats.get("connections_errors", 0)
            failing, self.errors_seen = errors > self.errors_seen, errors
            empty = self.out == 0 and stats.get("pool_available", 0) == 0
        if failing or empty:
            return StoreUnavailable(f"postgres: no connection could be made: {error}")
        return StoreBusy(f"postgres: every connection in use: {error}")

    def run(
        self,
        statement: str,
        params: dict[str, Any],
        prepare: bool | None,
        wait_s: float | None,
        statement_s: float,
    ) -> list[tuple[Any, ...]]:
        """The statement's rows, or _Broken, _Late, or the error psycopg raised. It waits
        for a connection up to wait_s (StoreBusy or StoreUnavailable past it), then has
        statement_s for itself."""
        import psycopg

        with self.connection(wait_s) as conn:
            fd = _dup(conn)
            try:
                watch = WATCHDOG.watch(fd, _monotonic() + statement_s)
                try:
                    cursor = conn.execute(statement, params, prepare=prepare)
                    rows = cursor.fetchall() if cursor.description else []
                except BaseException as error:
                    cut_off = WATCHDOG.done(watch)
                    if cut_off:  # its socket is shut: never back to the pool
                        conn.close()
                    if isinstance(error, psycopg.OperationalError):
                        if cut_off:
                            raise _Late(f"no answer within the deadline: {error}") from error
                        if conn.broken:  # lost under it, or ended by the server (a restart)
                            raise _Broken(str(error)) from error
                    raise
                if WATCHDOG.done(watch):  # cut just as the answer came: it is still the answer
                    conn.close()
                return rows
            finally:
                if fd is not None:
                    os.close(fd)

    def drain(self) -> None:
        """Replace every connection, at most once a second: after the server ended one in
        a shutdown or restart, it ended the others too."""
        now = _monotonic()
        with self._lock:
            if now - self._drained_at < 1.0:
                return
            self._drained_at = now
        self.pool.drain()

    def reset_after_fork(self) -> None:
        self.out, self._lock = 0, threading.Lock()


# Shutdown or restart of the server: every connection of the pool ended with it.
SERVER_ENDED = frozenset({"57P01", "57P02", "57P03"})


def startup(
    url: str, timeout_s: float, prepared: bool, server_timeouts: bool | None
) -> dict[str, Any]:
    """The connection arguments of from_url's pools. A setting the URL gives is kept; the
    timeouts are added to any `options` it has, ahead of them, so its own win."""
    from psycopg.conninfo import conninfo_to_dict

    given = conninfo_to_dict(url)
    statement_ms = max(1, round(timeout_s * 1000))
    if server_timeouts is None:
        server_timeouts = not _behind_rds_proxy(str(given.get("host", "")))
    ours: dict[str, Any] = {
        "connect_timeout": 2,  # psycopg's least; a caller waits timeout_s at most anyway
        "application_name": "agentcore-session-pool",
        # A peer that stops answering: on Linux the connection fails once data has gone
        # unacknowledged this long, rather than when TCP gives up minutes later.
        "tcp_user_timeout": max(1000, statement_ms * 2),
        "keepalives": 1,
        "keepalives_idle": 30,
        "keepalives_interval": 5,
        "keepalives_count": 3,
    }
    kwargs = {key: value for key, value in ours.items() if key not in given}
    if server_timeouts:
        # In the startup packet, so no SET is sent. RDS Proxy accepts only a few startup
        # parameters, and `options` is not one of them: see server_timeouts.
        timeouts = (
            f"-c statement_timeout={statement_ms} -c lock_timeout={max(1, statement_ms // 5)}"
            f" -c idle_in_transaction_session_timeout={statement_ms * 10}"
        )
        theirs = given.get("options")
        kwargs["options"] = f"{timeouts} {theirs}" if theirs else timeouts
    return kwargs | {"autocommit": True, "prepare_threshold": 5 if prepared else None}


def _behind_rds_proxy(host: str) -> bool:
    """An RDS Proxy endpoint: <name>.proxy-<id>.<region>.rds.amazonaws.com."""
    return any(".proxy-" in h and h.endswith(".rds.amazonaws.com") for h in host.split(","))
