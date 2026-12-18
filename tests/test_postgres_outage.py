"""How psycopg's errors and a PostgreSQL that is slow, busy or gone reach the pool: with
stand-ins for the connection pool, so no server is needed (see test_postgres_store)."""

from __future__ import annotations

import os
import threading
import time
import unittest
from unittest import mock

import agentcore_session_pool.stores._pause as pause_module
from agentcore_session_pool import Lease, StoreBusy, StoreUnavailable
from agentcore_session_pool.limits import Grant
from support import REAL_TIME, Clock, make

try:
    import psycopg
    import psycopg_pool
except ImportError:  # the base install: nothing here can run
    psycopg = None
else:
    import agentcore_session_pool.stores.postgres as postgres_store
    from agentcore_session_pool import PostgresStore

ANY = float("-inf")
TTL = 30.0
NOBODY_LISTENS = "postgresql://nobody@127.0.0.1:1/none"

needs_package = unittest.skipUnless(psycopg, "psycopg and psycopg-pool are not installed")


class TheDocs(unittest.TestCase):
    def test_show_the_tables_create_tables_makes(self):
        from agentcore_session_pool.stores._postgres_sql import DDL

        page = os.path.join(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
            "docs",
            "stores",
            "postgresql.md",
        )
        with open(page, encoding="utf-8") as f:
            self.assertIn(DDL.format(s="agentcore_session_pool"), f.read())


class FakeConnection:
    def __init__(self, pool):
        self.pool, self.broken = pool, False

    def execute(self, statement, params=None, prepare=None):
        self.pool.calls += 1
        error = self.pool.errors.pop(0) if self.pool.errors else self.pool.error
        self.pool.trying.set()
        self.pool.hold.wait(10)
        if error is not None:
            self.broken = getattr(error, "breaks", False)
            raise error
        return self.pool.answer

    def transaction(self):
        return mock.MagicMock()


class FakeCursor:
    description = None

    def fetchall(self):
        return []


class DeadPool:
    """Stands in for a pool whose statements all fail the same way (errors first, one
    each), or with error None answer with no rows."""

    max_size = 4

    def __init__(self, error=None, *errors):
        self.error, self.errors, self.calls, self.drained = error, list(errors), 0, 0
        self.answer, self.no_connection, self.connection_errors = FakeCursor(), None, 0
        self.hold, self.trying = threading.Event(), threading.Event()
        self.hold.set()

    def getconn(self, timeout=None):
        if self.no_connection is not None:
            raise self.no_connection
        return FakeConnection(self)

    def putconn(self, conn):
        return None

    def get_stats(self):
        return {"connections_errors": self.connection_errors}

    def drain(self):
        self.drained += 1

    def close(self):
        return None


def broken(message="server closed the connection unexpectedly"):
    error = psycopg.OperationalError(message)
    error.breaks = True
    return error


@needs_package
class Outage(unittest.TestCase):
    """A pool must go on without its store, and quickly: every failure reaches it as
    StoreUnavailable (StoreBusy when PostgreSQL is up but could not take the call in time),
    and a server just found unreachable is left alone for a moment."""

    def setUp(self):
        self.enterContext(mock.patch.object(postgres_store, "_sleep", lambda s: None))

    def store(self, error=None, *errors, **options):
        pool = DeadPool(error, *errors)
        return PostgresStore(pool, name="t", **options), pool

    def clock(self):
        clock = Clock(0.0)
        self.enterContext(mock.patch.object(pause_module, "_monotonic", clock))
        return clock

    def every_call(self, store):
        lease = Lease("s1", 1, "a", TTL, True)
        return [
            lambda: store.acquire("a", 0, TTL, ANY, ANY),
            lambda: store.register("s1", "a", 0, TTL, 4),
            lambda: store.renew(lease, 0, TTL),
            lambda: store.release(lease, 0),
            lambda: store.pop_draining(0, ANY, ANY),
            lambda: store.stopped("s1"),
            lambda: store.stops_due(0, 30),
            lambda: store.lease_due("a", 0, TTL, ANY, ANY, 0, 1),
            lambda: store.reap(0, 900),
            lambda: store.mark_recreated("s1", 0),
            lambda: store.flush(0),
            lambda: store.take_grant(0, 1.0, 0.0),
            lambda: store.book_grant(0, 1.0, 0.0),
            lambda: store.return_grant(Grant(0.0, 1.0, seq=1)),
            lambda: store.state(ANY, ANY),
            lambda: store.lead("k", 0, 30.0),
            lambda: store.resign("k"),
        ]

    def test_every_call_fails_as_store_unavailable(self):
        errors = [
            broken(),
            psycopg.errors.AdminShutdown("terminating connection"),
            psycopg.errors.QueryCanceled("canceling statement due to statement timeout"),
            psycopg.errors.InsufficientPrivilege("permission denied"),
            psycopg.errors.LockNotAvailable("could not obtain lock"),
        ]
        for error in errors:
            store, _ = self.store(error, outage_pause_s=0)
            for call in self.every_call(store):
                with self.subTest(error=type(error).__name__), self.assertRaises(StoreUnavailable):
                    call()

    def test_a_server_that_is_gone_or_stuck_stops_the_next_calls_for_a_moment(self):
        for error in [
            psycopg.errors.AdminShutdown("terminating connection due to administrator command"),
            psycopg.errors.CannotConnectNow("the database system is starting up"),
            psycopg.errors.QueryCanceled("canceling statement due to statement timeout"),
            psycopg.errors.TooManyConnections("sorry, too many clients already"),
            psycopg.errors.ConnectionFailure("connection failure"),
            psycopg.OperationalError("connection is lost"),
        ]:
            with self.subTest(error=type(error).__name__):
                store, pool = self.store(error, outage_pause_s=60)
                for _ in range(3):
                    with self.assertRaises(StoreUnavailable) as caught:
                        store.state(ANY, ANY)
                    self.assertNotIsInstance(caught.exception, StoreBusy)
                self.assertEqual(pool.calls, 1)

    def test_an_answer_does_not_stop_the_next_call(self):
        for error in [
            psycopg.errors.InsufficientPrivilege("permission denied for table sessions"),
            psycopg.errors.UndefinedTable('relation "sessions" does not exist'),
            psycopg.errors.ReadOnlySqlTransaction("cannot execute UPDATE in a read-only txn"),
        ]:
            with self.subTest(error=type(error).__name__):
                store, pool = self.store(error, outage_pause_s=60)
                for _ in range(2):
                    with self.assertRaises(StoreUnavailable) as caught:
                        store.state(ANY, ANY)
                    self.assertNotIsInstance(caught.exception, StoreBusy)
                self.assertEqual(pool.calls, 2)

    def test_a_lock_waited_for_too_long_is_tried_again_then_busy(self):
        for error in [
            psycopg.errors.LockNotAvailable("canceling statement due to lock timeout"),
            psycopg.errors.DeadlockDetected("deadlock detected"),
            psycopg.errors.SerializationFailure("could not serialize access"),
        ]:
            with self.subTest(error=type(error).__name__):
                store, pool = self.store(error, outage_pause_s=60)
                with self.assertRaises(StoreBusy):
                    store.flush(0)
                self.assertEqual(pool.calls, postgres_store._CONTENDED)
                with self.assertRaises(StoreBusy):
                    store.flush(0)  # no pause: tried at once
                self.assertEqual(pool.calls, postgres_store._CONTENDED * 2)

    def test_contention_is_tried_again_for_a_few_milliseconds_at_most(self):
        slept = []
        self.enterContext(mock.patch.object(postgres_store, "_sleep", slept.append))
        self.enterContext(mock.patch.object(postgres_store.random, "uniform", lambda a, b: b))
        lock = psycopg.errors.LockNotAvailable("lock timeout")
        store, pool = self.store(None, lock, lock, lock)
        self.assertEqual(store.flush(0), [])
        self.assertEqual(pool.calls, 4)
        self.assertLessEqual(sum(slept), 0.03)

    def test_a_broken_connection_is_sent_again_once_on_a_new_one(self):
        store, pool = self.store(None, broken())
        self.assertEqual(store.flush(0), [])
        self.assertEqual(pool.calls, 2)
        self.assertIsNone(store._outage.try_again_at)

    def test_a_connection_the_server_ended_is_sent_again_on_a_new_one(self):
        # A restart ends every connection with AdminShutdown: measured, sending again on a
        # new connection cut the cold starts after a restart from about 3 s to 1.5 s.
        ended = psycopg.errors.AdminShutdown("terminating connection due to administrator command")
        ended.breaks = True
        store, pool = self.store(None, ended)
        self.assertEqual(store.flush(0), [])
        self.assertEqual(pool.calls, 2)

    def test_a_connection_broken_twice_is_unreachable(self):
        store, pool = self.store(broken(), outage_pause_s=60)
        with self.assertRaises(StoreUnavailable):
            store.state(ANY, ANY)
        with self.assertRaisesRegex(StoreUnavailable, "a moment ago"):
            store.state(ANY, ANY)
        self.assertEqual(pool.calls, 2)

    def test_idle_connections_are_replaced_once_however_many_find_them_broken(self):
        clock = self.clock()
        ended = psycopg.errors.AdminShutdown("terminating connection")
        ended.breaks = True
        store, pool = self.store(None, ended, None, ended, None, ended)
        for _ in range(3):
            store.flush(0)
        self.assertEqual(pool.drained, 1)
        clock.t = 2
        store.flush(0)
        self.assertEqual(pool.drained, 1)  # no more broken ones

    def test_every_connection_in_use_is_busy_not_down(self):
        store, pool = self.store(outage_pause_s=60)
        pool.no_connection = psycopg_pool.PoolTimeout("couldn't get a connection")
        store._lane.out = pool.max_size  # the store's own callers hold them all
        for _ in range(3):
            with self.assertRaises(StoreBusy):
                store.state(ANY, ANY)
        self.assertIsNone(store._outage.try_again_at)

    def test_no_connection_while_some_are_free_means_none_can_be_made(self):
        store, pool = self.store(outage_pause_s=60)
        pool.no_connection = psycopg_pool.PoolTimeout("couldn't get a connection")
        with self.assertRaises(StoreUnavailable) as caught:
            store.state(ANY, ANY)
        self.assertNotIsInstance(caught.exception, StoreBusy)
        self.assertIsNotNone(store._outage.try_again_at)

    def test_failed_connection_attempts_mean_down_even_with_every_connection_out(self):
        store, pool = self.store(outage_pause_s=60)
        pool.no_connection = psycopg_pool.PoolTimeout("couldn't get a connection")
        store._lane.out, pool.connection_errors = pool.max_size, 3
        with self.assertRaises(StoreUnavailable) as caught:
            store.state(ANY, ANY)
        self.assertNotIsInstance(caught.exception, StoreBusy)

    def test_it_tries_again_after_a_moment(self):
        clock = self.clock()
        store, pool = self.store(broken(), outage_pause_s=5)
        for clock.t, tried in [(0, 2), (4.9, 2), (5, 4), (9.9, 4), (10, 6)]:
            with self.assertRaises(StoreUnavailable):
                store.state(ANY, ANY)
            self.assertEqual(pool.calls, tried, clock.t)

    def test_while_one_caller_finds_out_the_others_do_not_wait(self):
        clock = self.clock()
        store, pool = self.store(psycopg.errors.AdminShutdown("shutdown"), outage_pause_s=5)
        with self.assertRaises(StoreUnavailable):
            store.state(ANY, ANY)
        clock.t = 6
        pool.hold.clear()
        pool.trying.clear()
        probe = threading.Thread(target=self.assertRaises, args=(StoreUnavailable, store.flush, 0))
        probe.start()
        self.assertTrue(pool.trying.wait(5))
        for _ in range(5):
            with self.assertRaisesRegex(StoreUnavailable, "a moment ago"):
                store.state(ANY, ANY)
        pool.hold.set()
        probe.join(5)
        self.assertEqual(pool.calls, 2)

    def test_any_answer_ends_the_pause(self):
        # The DynamoDB review found the call that tried again got an answer (busy), yet
        # the calls after it were still turned away as if the store were unreachable.
        for answer in [
            psycopg.errors.LockNotAvailable("lock timeout"),
            psycopg.errors.InsufficientPrivilege("permission denied"),
        ]:
            with self.subTest(answer=type(answer).__name__):
                clock = self.clock()
                store, pool = self.store(broken(), outage_pause_s=5)
                with self.assertRaises(StoreUnavailable):
                    store.state(ANY, ANY)
                clock.t = 6
                pool.error = answer
                with self.assertRaises(StoreUnavailable):
                    store.flush(0)
                pool.error = None
                calls = pool.calls
                store.resign("k")  # at once: not "a moment ago"
                self.assertEqual(pool.calls, calls + 1)

    def test_a_registration_that_collides_with_another_gets_none(self):
        store, _ = self.store(psycopg.errors.UniqueViolation("duplicate key value"))
        self.assertIsNone(store.register("s1", "a", 0, TTL, 4))

    def test_the_cause_is_kept(self):
        error = psycopg.errors.InsufficientPrivilege("permission denied for schema")
        store, _ = self.store(error)
        with self.assertRaises(StoreUnavailable) as caught:
            store.state(ANY, ANY)
        self.assertIs(caught.exception.__cause__, error)
        self.assertIn("permission denied", str(caught.exception))

    def test_a_bug_in_the_caller_still_raises(self):
        store, _ = self.store(TypeError("not a database error"))
        with self.assertRaises(TypeError):
            store.state(ANY, ANY)

    def test_a_pool_whose_postgres_is_gone_still_serves(self):
        store = PostgresStore.from_url(NOBODY_LISTENS, name="default", timeout_s=0.2)
        self.addCleanup(store.close)
        pool, _, runtime = make(clock=REAL_TIME, store=store)
        started = time.monotonic()
        leases = [pool.acquire() for _ in range(20)]
        self.assertLess(time.monotonic() - started, 2)
        self.assertEqual({lease.managed for lease in leases}, {False})  # fresh sessions
        for lease in leases:
            pool.release(lease)
        self.assertEqual(sorted(runtime.stopped), sorted(lease.session_id for lease in leases))
        self.assertGreater(pool.stats.store_errors, 0)

    def test_a_forked_process_makes_pools_of_its_own(self):
        store = PostgresStore.from_url(
            NOBODY_LISTENS, name="default", timeout_s=0.05, outage_pause_s=0
        )
        self.addCleanup(store.close)
        parents = store._lane.pool
        store._reset_after_fork()  # as a fork does in the child
        with self.assertRaises(StoreUnavailable):
            store.state(ANY, ANY)
        self.assertIsNot(store._lane.pool, parents)
        self.assertIn(parents, store._left_behind)  # never closed: the parent's sessions
        self.addCleanup(parents.close)
        self.addCleanup(store._returns_lane.pool.close)

    def test_from_url_gives_up_quickly(self):
        store = PostgresStore.from_url(
            NOBODY_LISTENS, name="default", timeout_s=0.3, max_connections=7
        )
        self.addCleanup(store.close)
        pool = store._lane.pool
        self.assertEqual((pool.timeout, pool.max_size), (0.3, 7))
        self.assertEqual(store._returns_lane.pool.max_size, 2)
        self.assertIn("statement_timeout=300", pool.kwargs["options"])
        self.assertIn("lock_timeout=60", pool.kwargs["options"])
        self.assertTrue(pool.kwargs["autocommit"])
        self.assertIsNone(pool.kwargs["prepare_threshold"])


if __name__ == "__main__":
    unittest.main()
