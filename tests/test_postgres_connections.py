"""PostgresStore's connections, without a server: the deadline every call keeps, telling a
busy pool from an unreachable server, replacing connections, forked processes, and the
startup settings from_url makes (test_postgres_outage covers the errors)."""

from __future__ import annotations

import contextlib
import os
import socket
import threading
import time
import unittest
from unittest import mock

from agentcore_session_pool import StoreBusy, StoreUnavailable
from support import Clock

try:
    import psycopg
    import psycopg_pool
except ImportError:  # the base install: nothing here can run
    psycopg = None
else:
    import agentcore_session_pool.stores._postgres_conn as conn_module
    import agentcore_session_pool.stores.postgres as postgres_store
    from agentcore_session_pool import PostgresStore

ANY = float("-inf")
NOBODY_LISTENS = "postgresql://nobody@127.0.0.1:1/none"
PROXY = "postgresql://app@my-proxy.proxy-abcdefghijkl.ap-northeast-1.rds.amazonaws.com/app"

needs_package = unittest.skipUnless(psycopg, "psycopg and psycopg-pool are not installed")


class StuckConnection:
    """Waits on a real socket for an answer that never comes, as psycopg waits on a server
    that is frozen or a proxy that holds the query: only the socket ending lets it go."""

    def __init__(self, pool, answer_after=None):
        self.pool, self.broken, self.closed = pool, False, False
        self._ours, self._theirs = socket.socketpair()
        self._ours.settimeout(3)  # a test that fails, rather than one that hangs
        self.answer_after = answer_after
        self.pgconn = mock.Mock(socket=self._ours.fileno())

    def execute(self, statement, params=None, prepare=None):
        self.pool.calls += 1
        if self.answer_after is not None:
            time.sleep(self.answer_after)
            if self.pool.answer_error is not None:
                raise self.pool.answer_error
            return self.pool.answer
        if self._ours.recv(1) == b"":  # ended under it
            self.broken = True
            raise psycopg.OperationalError("server closed the connection unexpectedly")
        return self.pool.answer

    def close(self):
        self.closed = True

    def release(self):
        self._theirs.close()
        self._ours.close()


class Rows:
    description = None

    def fetchall(self):
        return []


class StuckPool:
    """A pool whose every connection waits forever (or answers after answer_after)."""

    max_size = 4
    timeout = 30.0

    def __init__(self, answer_after=None):
        self.calls, self.answer, self.drained, self.closed = 0, Rows(), 0, False
        self.answer_after, self.given, self.stats = answer_after, [], {"pool_available": 1}
        self.no_connection, self.wait_for_connection, self.answer_error = None, 0.0, None

    def getconn(self, timeout=None):
        if self.no_connection is not None:
            raise self.no_connection
        time.sleep(self.wait_for_connection)  # behind other callers for a free one
        conn = StuckConnection(self, self.answer_after)
        self.given.append(conn)
        return conn

    def putconn(self, conn):
        conn.release()

    def get_stats(self):
        return dict(self.stats)

    def drain(self):
        self.drained += 1

    def close(self):
        self.closed = True


@needs_package
class Deadline(unittest.TestCase):
    """statement_timeout is kept by the server: a frozen server, or RDS Proxy holding the
    query through a failover, keeps none. The store keeps its own deadline."""

    def store(self, timeout_s=0.2, **pool_options):
        pool = StuckPool(**pool_options)
        return PostgresStore(pool, name="t", timeout_s=timeout_s, outage_pause_s=60), pool

    def test_a_statement_with_no_answer_fails_at_the_deadline(self):
        store, pool = self.store(timeout_s=0.2)
        started = time.monotonic()
        with self.assertRaises(StoreUnavailable) as caught:
            store.state(ANY, ANY)
        took = time.monotonic() - started
        self.assertNotIsInstance(caught.exception, StoreBusy)
        self.assertGreaterEqual(took, 0.2)
        self.assertLess(took, 0.2 + postgres_store._SLACK_S + 0.2)
        self.assertEqual(pool.calls, 1)  # not sent again: it may have been applied

    def test_the_next_calls_are_turned_away_at_once(self):
        store, pool = self.store(timeout_s=0.1)
        with self.assertRaises(StoreUnavailable):
            store.state(ANY, ANY)
        started = time.monotonic()
        with self.assertRaisesRegex(StoreUnavailable, "a moment ago"):
            store.flush(0)
        self.assertLess(time.monotonic() - started, 0.05)
        self.assertEqual(pool.calls, 1)

    def test_many_callers_stuck_at_once_all_get_out_in_time(self):
        store, _pool = self.store(timeout_s=0.2)
        took, lock = [], threading.Lock()

        def call():
            started = time.monotonic()
            with contextlib.suppress(StoreUnavailable):
                store.flush(0)
            with lock:
                took.append(time.monotonic() - started)

        threads = [threading.Thread(target=call) for _ in range(20)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(5)
        self.assertEqual(len(took), 20)
        self.assertLess(max(took), 0.2 + postgres_store._SLACK_S + 0.3)

    def test_an_answer_in_time_is_not_cut(self):
        store, pool = self.store(timeout_s=0.5, answer_after=0.01)
        self.assertEqual(store.flush(0), [])
        self.assertFalse(any(conn.closed for conn in pool.given))

    def test_a_store_given_a_pool_without_timeout_s_keeps_the_pools(self):
        pool = StuckPool()
        pool.timeout = 0.1
        store = PostgresStore(pool, name="t", outage_pause_s=60)
        started = time.monotonic()
        with self.assertRaises(StoreUnavailable):
            store.state(ANY, ANY)
        self.assertLess(time.monotonic() - started, 0.1 + postgres_store._SLACK_S + 0.2)


@needs_package
class Watchdog(unittest.TestCase):
    def test_a_statement_done_before_its_deadline_is_left_alone(self):
        cut = self.enterContext(mock.patch.object(conn_module, "cut"))
        watch = conn_module.WATCHDOG.watch(mock.Mock(), time.monotonic() + 0.05)
        self.assertFalse(conn_module.WATCHDOG.done(watch))
        late = conn_module.WATCHDOG.watch(mock.Mock(), time.monotonic() + 0.06)
        time.sleep(0.15)
        self.assertTrue(conn_module.WATCHDOG.done(late))
        cut.assert_called_once()

    def test_a_closed_connection_has_no_socket_to_copy(self):
        conn = mock.Mock()
        type(conn.pgconn).socket = mock.PropertyMock(side_effect=psycopg.OperationalError)
        self.assertIsNone(conn_module._dup(conn))

    def test_cutting_a_closed_descriptor_does_nothing(self):
        ours, theirs = socket.socketpair()
        fd = ours.detach()
        theirs.close()
        os.close(fd)
        conn_module.cut(fd)  # no error

    def test_a_cut_socket_keeps_its_descriptor(self):
        ours, theirs = socket.socketpair()
        self.addCleanup(ours.close)
        self.addCleanup(theirs.close)
        conn_module.cut(ours.fileno())
        self.assertEqual(ours.recv(1), b"")  # ended
        os.fstat(ours.fileno())  # still open: psycopg closes it, not the watchdog


@needs_package
class BusyOrDown(unittest.TestCase):
    """A pool grows a connection at a time: callers arriving together wait for it to catch
    up. That is busy. Down is when connecting fails, or there is no connection at all."""

    def store(self, **stats):
        pool = StuckPool(answer_after=0)
        pool.stats = {"pool_available": 0, "connections_errors": 0, **stats}
        pool.no_connection = psycopg_pool.PoolTimeout("couldn't get a connection")
        return PostgresStore(pool, name="t", timeout_s=0.1, outage_pause_s=60), pool

    def test_a_pool_still_growing_is_busy(self):
        store, _ = self.store()
        store._lane.out = 1  # one in use, of 4 it may have
        with self.assertRaises(StoreBusy):
            store.state(ANY, ANY)
        self.assertIsNone(store._outage.try_again_at)

    def test_a_pool_with_no_connection_at_all_is_down(self):
        store, _ = self.store()
        with self.assertRaises(StoreUnavailable) as caught:
            store.state(ANY, ANY)
        self.assertNotIsInstance(caught.exception, StoreBusy)

    def test_failed_attempts_to_connect_are_down(self):
        store, pool = self.store()
        store._lane.out = 1
        pool.stats["connections_errors"] = 2
        with self.assertRaises(StoreUnavailable) as caught:
            store.state(ANY, ANY)
        self.assertNotIsInstance(caught.exception, StoreBusy)

    def test_attempts_that_failed_before_the_last_connection_was_given_are_old_news(self):
        store, pool = self.store()
        pool.no_connection = None
        pool.stats["connections_errors"] = 2
        store.flush(0)  # a connection was given after those failures
        pool.no_connection = psycopg_pool.PoolTimeout("couldn't get a connection")
        store._lane.out = 1
        with self.assertRaises(StoreBusy):
            store.state(ANY, ANY)


@needs_package
class Replacing(unittest.TestCase):
    """Only a server that ended its connections (a restart) has every idle connection gone
    with it: one connection lost on its own does not replace the rest."""

    def store(self, error):
        from test_postgres_outage import DeadPool

        pool = DeadPool(None, error)
        return PostgresStore(pool, name="t", outage_pause_s=60), pool

    def test_one_lost_connection_does_not_replace_the_others(self):
        from test_postgres_outage import broken

        store, pool = self.store(broken())
        self.assertEqual(store.flush(0), [])
        self.assertEqual((pool.calls, pool.drained), (2, 0))

    def test_a_server_shutting_down_replaces_them(self):
        for error in [
            psycopg.errors.AdminShutdown("terminating connection due to administrator command"),
            psycopg.errors.CrashShutdown("terminating connection because of crash"),
        ]:
            with self.subTest(error=type(error).__name__):
                error.breaks = True
                store, pool = self.store(error)
                self.assertEqual(store.flush(0), [])
                self.assertEqual((pool.calls, pool.drained), (2, 1))


@needs_package
class Forked(unittest.TestCase):
    def forked_child(self, store):
        """What a fork leaves the child: the parent's objects, then the at-fork reset."""
        store._reset_after_fork()

    def test_closing_the_store_in_a_child_leaves_the_parents_pools_open(self):
        from test_postgres_outage import DeadPool

        pool, returns = DeadPool(), DeadPool()
        pool.close = returns.close = mock.Mock()
        store = PostgresStore(pool, name="t", returns_connection_pool=returns)
        self.forked_child(store)
        store.close()
        pool.close.assert_not_called()

    def test_from_url_pools_closed_in_a_child_are_the_childs_own(self):
        store = PostgresStore.from_url(
            NOBODY_LISTENS, name="default", timeout_s=0.05, outage_pause_s=0
        )
        parents = (store._lane.pool, store._returns_lane.pool)
        self.addCleanup(lambda: [p.close() for p in parents])
        self.forked_child(store)
        with self.assertRaises(StoreUnavailable):
            store.state(ANY, ANY)  # makes the child's pools
        childs = store._lane.pool
        self.assertNotIn(childs, parents)
        store.close()
        self.assertTrue(childs.closed)
        self.assertFalse(any(p.closed for p in parents))

    def test_threads_finding_the_fork_together_make_one_set_of_pools(self):
        store = PostgresStore.from_url(
            NOBODY_LISTENS, name="default", timeout_s=0.05, outage_pause_s=0
        )
        parents = (store._lane.pool, store._returns_lane.pool)
        self.addCleanup(lambda: [p.close() for p in parents])
        made, real = [], store._make_pools
        assert real is not None

        def slow_make():
            time.sleep(0.05)
            pools = real()
            made.append(pools)
            return pools

        store._make_pools = slow_make
        self.forked_child(store)
        threads = [threading.Thread(target=self.call, args=(store,)) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(5)
        self.addCleanup(store.close)
        self.assertEqual(len(made), 1)

    @staticmethod
    def call(store):
        with contextlib.suppress(StoreUnavailable):
            store.state(ANY, ANY)


@needs_package
class Startup(unittest.TestCase):
    """What from_url's pools send when they connect."""

    def kwargs(self, url=NOBODY_LISTENS, **options):
        store = PostgresStore.from_url(url, name="default", timeout_s=0.3, **options)
        self.addCleanup(store.close)
        return store._lane.pool.kwargs

    def test_timeouts_go_in_the_startup_options(self):
        options = self.kwargs()["options"]
        self.assertIn("statement_timeout=300", options)
        self.assertIn("lock_timeout=60", options)

    def test_rds_proxy_gets_no_options(self):
        # RDS Proxy takes only user, database, application_name, client_encoding,
        # DateStyle, TimeZone, extra_float_digits and search_path at startup.
        self.assertNotIn("options", self.kwargs(PROXY))

    def test_server_timeouts_can_be_turned_off_or_on(self):
        self.assertNotIn("options", self.kwargs(server_timeouts=False))
        self.assertIn("statement_timeout=300", self.kwargs(PROXY, server_timeouts=True)["options"])

    def test_options_in_the_url_are_kept_and_win(self):
        options = self.kwargs(f"{NOBODY_LISTENS}?options=-c%20statement_timeout%3D900")["options"]
        self.assertTrue(options.endswith("-c statement_timeout=900"), options)
        self.assertIn("lock_timeout=60", options)

    def test_settings_in_the_url_are_kept(self):
        kwargs = self.kwargs(f"{NOBODY_LISTENS}?connect_timeout=7&application_name=mine")
        self.assertNotIn("connect_timeout", kwargs)  # the URL's 7 stands
        self.assertNotIn("application_name", kwargs)
        self.assertEqual(self.kwargs()["connect_timeout"], 2)

    def test_settings_in_a_key_value_string_are_kept(self):
        kwargs = self.kwargs("host=127.0.0.1 port=1 user=nobody connect_timeout=9")
        self.assertNotIn("connect_timeout", kwargs)


@needs_package
class TimeOfItsOwn(unittest.TestCase):
    """Waiting for a connection is bounded by timeout_s (busy); a statement then has its
    own deadline, timeout_s and the slack, from when it has its connection. Only one that
    used all of it counts as down."""

    def test_a_statement_that_waited_for_its_connection_still_gets_its_whole_time(self):
        pool = StuckPool(answer_after=0.3)
        pool.wait_for_connection = 0.35
        store = PostgresStore(pool, name="t", timeout_s=0.4, outage_pause_s=60)
        self.assertEqual(store.flush(0), [])
        self.assertIsNone(store._outage.try_again_at)
        self.assertFalse(any(conn.closed for conn in pool.given))

    def test_a_connection_cut_while_an_answer_came_never_goes_back_to_the_pool(self):
        pool = StuckPool(answer_after=0.3)
        pool.answer_error = psycopg.errors.UniqueViolation("duplicate key value")
        store = PostgresStore(pool, name="t", timeout_s=0.05, outage_pause_s=60)
        self.assertIsNone(store.register("s1", "a", 0, 30, 4))  # the answer that came
        self.assertTrue(pool.given[0].closed)

    def test_the_cut_reaches_a_connection_whose_socket_psycopg_no_longer_shows(self):
        pool = StuckPool()
        store = PostgresStore(pool, name="t", timeout_s=0.1, outage_pause_s=60)
        real = pool.getconn

        def hidden_later(timeout=None):
            conn = real(timeout)
            fd, until = conn._ours.fileno(), time.monotonic() + 0.05
            type(conn.pgconn).socket = mock.PropertyMock(  # libpq lets go of it soon after
                side_effect=lambda: fd if time.monotonic() < until else _gone()
            )
            return conn

        pool.getconn = hidden_later
        started = time.monotonic()
        with self.assertRaises(StoreUnavailable):
            store.state(ANY, ANY)
        self.assertLess(time.monotonic() - started, 1.0)

    def test_the_copy_of_the_socket_is_closed_when_the_call_ends(self):
        store = PostgresStore(StuckPool(answer_after=0), name="t", timeout_s=0.5)
        before = _open_descriptors()
        for _ in range(50):
            store.flush(0)
        self.assertLessEqual(_open_descriptors(), before + 2)

    def test_after_a_broken_connection_with_no_time_left_it_reads_as_unreachable(self):
        from test_postgres_outage import DeadPool, broken

        clock = Clock(0.0)
        pool = DeadPool(None, broken())
        real = pool.getconn

        def late(timeout=None):
            clock.t += 10.0  # the first copy took all the call's time
            return real(timeout)

        pool.getconn = late
        store = PostgresStore(pool, name="t", timeout_s=0.1, outage_pause_s=60)
        with (
            mock.patch.object(conn_module, "_monotonic", clock),
            self.assertRaises(StoreUnavailable) as caught,
        ):
            store.flush(0)
        self.assertNotIsInstance(caught.exception, StoreBusy)
        self.assertIsNotNone(store._outage.try_again_at)
        self.assertEqual(pool.calls, 1)

    def test_contention_with_no_time_left_is_busy(self):
        from test_postgres_outage import DeadPool

        clock = Clock(0.0)
        pool = DeadPool(psycopg.errors.LockNotAvailable("lock timeout"))
        store = PostgresStore(pool, name="t", timeout_s=0.1)

        def sleep(seconds):
            clock.t += 1.0  # each backoff runs past the call's time

        with (
            mock.patch.object(conn_module, "_monotonic", clock),
            mock.patch.object(postgres_store, "_sleep", sleep),
            self.assertRaises(StoreBusy),
        ):
            store.flush(0)
        self.assertEqual(pool.calls, 1)


@needs_package
class NoWatchdog(unittest.TestCase):
    def test_a_watchdog_that_cannot_start_fails_that_call_as_busy_and_tries_again(self):
        dog = conn_module._Watchdog()
        with (
            mock.patch.object(threading.Thread, "start", side_effect=RuntimeError("no threads")),
            self.assertRaises(StoreBusy),
        ):
            dog.watch(-1, time.monotonic() + 60)
        watch = dog.watch(-1, time.monotonic() + 60)  # started this time
        self.assertFalse(dog.done(watch))


@needs_package
class GivenPoolAfterFork(unittest.TestCase):
    def test_a_store_on_a_pool_made_before_the_fork_says_so(self):
        from test_postgres_outage import DeadPool

        pool = DeadPool()
        store = PostgresStore(pool, name="t")
        store._reset_after_fork()
        with self.assertRaisesRegex(RuntimeError, "fork"):
            store.state(ANY, ANY)
        self.assertEqual(pool.calls, 0)


def _gone():
    raise psycopg.OperationalError("the connection is lost")


def _open_descriptors():
    return len(os.listdir("/dev/fd"))


if __name__ == "__main__":
    unittest.main()
