"""PostgresStore on a real PostgreSQL: the contract every SessionStore meets, what only a
store shared between processes can get wrong. test_postgres_outage covers its errors.

    TEST_POSTGRES_URL=postgresql://postgres:test@127.0.0.1:5432/pool pytest tests/

Without TEST_POSTGRES_URL the tests that need a server are skipped. With it, a server that
cannot be reached fails them: CI must not pass by skipping. The tests make one schema of
their own (pool_test_<random>), give every test a pool name of its own, delete its rows
afterwards and drop the schema at the end; nothing else in the database is touched.
"""

from __future__ import annotations

import itertools
import json
import math
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import uuid

from agentcore_session_pool import Lease, PoolState, StoreBusy, StoreUnavailable
from same_as_memory import SameAsMemoryStore
from store_contract import StoreContract
from support import REAL_TIME, make

try:
    import psycopg
    import psycopg_pool
except ImportError:  # the base install: nothing here can run
    psycopg = None
else:
    import agentcore_session_pool.stores.postgres as postgres_store
    from agentcore_session_pool import PostgresStore

URL = os.environ.get("TEST_POSTGRES_URL")
SLOW_RUNNER_S = 5.0  # timeout_s for stores whose tests are not about time
WORKER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "postgres_worker.py")
ANY = float("-inf")
TTL = 30.0
NOBODY_LISTENS = "postgresql://nobody@127.0.0.1:1/none"
SCHEMA = f"pool_test_{uuid.uuid4().hex[:12]}"

needs_package = unittest.skipUnless(psycopg, "psycopg and psycopg-pool are not installed")
needs_server = unittest.skipUnless(
    psycopg and URL, "set TEST_POSTGRES_URL to test on a real PostgreSQL"
)
_made = []


def setUpModule():
    if psycopg and URL:
        store = PostgresStore.from_url(URL, name="default", schema=SCHEMA)
        try:
            store.create_tables()
        finally:
            store.close()
        _made.append(SCHEMA)


def tearDownModule():
    if _made:
        with psycopg.connect(URL, autocommit=True) as conn:
            conn.execute(f'DROP SCHEMA "{SCHEMA}" CASCADE')


class OnPostgres:
    """Stores on the test schema, under pool names nothing else uses."""

    def setUp(self):
        self.stores, self.names = [], set()
        self.addCleanup(self.forget)
        super().setUp()

    def new_store(self, name=None, **options):
        name = name or uuid.uuid4().hex[:8]
        self.names.add(name)
        # A slow CI runner misses the default 0.5 s deadline now and then (run 4); tests of
        # deadlines and timeouts pass timeout_s themselves.
        options = {"schema": SCHEMA, "timeout_s": SLOW_RUNNER_S, **options}
        store = PostgresStore.from_url(URL, name=name, **options)
        self.stores.append(store)
        return store

    def sql(self, query, *params):
        with psycopg.connect(URL, autocommit=True) as conn:
            cursor = conn.execute(query, params)
            return cursor.fetchall() if cursor.description else []

    def forget(self, names=None):
        """Delete the rows of the test's pools, as losing the data would."""
        for table in ("sessions", "pools"):
            for name in names or self.names:
                self.sql(f'DELETE FROM "{SCHEMA}".{table} WHERE pool = %s', name)

    def tearDown(self):
        super().tearDown()
        for store in self.stores:
            store.close()


@needs_server
class PostgresStoreContract(OnPostgres, StoreContract, unittest.TestCase):
    """The same tests MemoryStore, RedisStore and DynamoDBStore pass. They hand in every
    time themselves, so the schedule goes by the caller's clock; ServerClock covers the
    server's own."""

    def new_store(self):
        return super().new_store(server_time=False)


@needs_server
class SameAsMemoryStoreOnPostgres(OnPostgres, SameAsMemoryStore, unittest.TestCase):
    SAME_TOKENS = False  # random numbers, not a count

    def shared_store(self):
        return self.new_store(server_time=False)


@needs_server
class Times(OnPostgres, unittest.TestCase):
    """double precision keeps a float digit for digit: cutoffs are exact."""

    T = 1797325008.1234567

    def test_a_lease_expires_at_its_time_and_not_before(self):
        store = self.new_store()
        lease = store.register("s1", "a", self.T, TTL, 4)
        self.assertEqual(lease.expires_at, self.T + TTL)
        just_before = math.nextafter(self.T + TTL, 0)
        self.assertEqual(store.reap(just_before, 900).expired_leases, [])
        self.assertEqual(store.reap(self.T + TTL, 900).expired_leases, ["s1"])

    def test_the_idle_cutoff_is_exact(self):
        store = self.new_store()
        store.release(store.register("s1", "a", self.T, TTL, 4), self.T)
        self.assertIsNone(store.acquire("b", self.T + 1, TTL, self.T, ANY))
        just_before = math.nextafter(self.T, 0)
        self.assertEqual(store.state(just_before, ANY).free, 1)
        self.assertIsNotNone(store.acquire("b", self.T + 1, TTL, just_before, ANY))

    def test_the_age_cutoff_is_exact(self):
        store = self.new_store()
        store.release(store.register("s1", "a", self.T, TTL, 4), self.T + 1)
        self.assertEqual(store.state(ANY, self.T).free, 0)
        self.assertEqual(store.state(ANY, math.nextafter(self.T, 0)).free, 1)

    def test_a_session_idles_out_at_its_time_and_not_before(self):
        store = self.new_store()
        store.release(store.register("s1", "a", self.T, TTL, 4), self.T)
        self.assertEqual(store.reap(math.nextafter(self.T + 900, 0), 900).idle_gone, [])
        self.assertEqual(store.reap(self.T + 900, 900).idle_gone, ["s1"])

    def test_the_schedule_is_the_same_sum_python_makes(self):
        store = self.new_store(server_time=False)
        first = store.book_grant(self.T, 0.05, 0.0)
        second = store.book_grant(self.T, 0.05, 0.0)
        self.assertEqual((first.wait, first.slot), (0.0, self.T))
        self.assertEqual((second.wait, second.slot), (self.T + 0.05 - self.T, self.T + 0.05))

    def test_infinite_cutoffs_rule_nothing_out(self):
        store = self.new_store()
        store.release(store.register("s1", "a", self.T, TTL, 4), self.T)
        self.assertEqual(store.state(-math.inf, -math.inf).free, 1)
        self.assertEqual(store.state(math.inf, -math.inf).draining, 1)


@needs_server
class ServerClock(OnPostgres, unittest.TestCase):
    """Unless told otherwise the schedule and the lead go by PostgreSQL's clock."""

    def test_callers_whose_clocks_disagree_share_one_schedule(self):
        store = self.new_store()
        clocks = [0.0, 10.0**12, 500.0, time.time() + 3600]
        took = [store.take_grant(now, 60.0, 0.0) for now in clocks]
        self.assertEqual([g is not None for g in took], [True, False, False, False])

    def test_a_burst_is_granted_at_once_then_the_rate_applies(self):
        store = self.new_store()
        took = [store.take_grant(0.0, 60.0, 4 * 60.0) for _ in range(8)]
        self.assertEqual(sum(g is not None for g in took), 5)

    def test_a_booking_waits_until_the_server_says_it_is_time(self):
        store = self.new_store()
        first = store.book_grant(0.0, 60.0, 0.0)
        second = store.book_grant(0.0, 60.0, 0.0)
        [(server_now,)] = self.sql("SELECT extract(epoch FROM clock_timestamp())::float8")
        self.assertEqual(first.wait, 0)
        self.assertAlmostEqual(first.slot, server_now, delta=5)
        self.assertEqual(second.slot, first.slot + 60.0)
        self.assertTrue(55 < second.wait <= 60, second.wait)

    def test_the_lead_is_timed_by_the_servers_clock(self):
        store = self.new_store()
        self.assertTrue(store.lead("k1", 0.0, 60.0))
        self.assertFalse(store.lead("k2", 10.0**12, 60.0))  # a clock far ahead
        store.resign("k1")
        self.assertTrue(store.lead("k2", 0.0, 60.0))


@needs_server
class SentTwice(OnPostgres, unittest.TestCase):
    """The store sends a statement again when its connection broke under it."""

    def test_a_registration_sent_twice_is_one_lease(self):
        store = self.new_store()
        first = store._register("s1", "a", 5.0, 5.0 + TTL, 4, token=77)
        again = store._register("s1", "a", 5.0, 5.0 + TTL, 4, token=77)
        self.assertEqual(again, first)
        self.assertEqual(store.state(ANY, ANY).leased, 1)
        self.assertEqual(self.held(store), 1)
        self.assertEqual(store.release(again, 6.0), "freed")

    def test_another_registration_of_the_same_session_is_refused(self):
        store = self.new_store()
        store.register("s1", "a", 5.0, TTL, 4)
        self.assertIsNone(store.register("s1", "a", 5.0, TTL, 4))  # a new token: not a resend
        self.assertEqual(self.held(store), 1)

    def test_a_late_copy_does_not_get_a_lease_that_has_moved_on(self):
        store = self.new_store()
        first = store._register("s1", "a", 5.0, 5.0 + TTL, 4, token=77)
        store.release(first, 7.0)
        self.assertIsNone(store._register("s1", "a", 5.0, 5.0 + TTL, 4, token=77))
        current = store.acquire("b", 8.0, TTL, ANY, ANY)
        self.assertIsNone(store._register("s1", "a", 5.0, 5.0 + TTL, 4, token=77))
        self.assertEqual(store.release(current, 9.0), "freed")

    def test_a_stop_reported_twice_frees_one_slot(self):
        store = self.new_store()
        store.release(store.register("s1", "a", 0, TTL, 2), 1, retire=True)
        store.register("s2", "a", 0, TTL, 2)
        store.stopped("s1")
        store.stopped("s1")
        self.assertEqual(self.held(store), 1)
        self.assertIsNotNone(store.register("s3", "a", 2, TTL, 2))
        self.assertIsNone(store.register("s4", "a", 2, TTL, 2))

    def held(self, store):
        [(held,)] = self.sql(f'SELECT held FROM "{SCHEMA}".pools WHERE pool = %s', store._name)
        return held


@needs_server
class SentAgain(OnPostgres, unittest.TestCase):
    """Every statement's connection breaks after PostgreSQL applied it, before its answer
    came: sent again, it must answer as the first copy would have, and do no more."""

    def store(self):
        store = self.new_store(server_time=False)
        for lane in {store._lane, store._returns_lane}:
            lane.run = self.lost_answer(lane.run)
        return store

    def lost_answer(self, run):
        def once_lost(statement, params, *timing):
            rows = run(statement, params, *timing)
            if not params["again"] and self.losing:
                raise postgres_store._Broken("lost") from psycopg.OperationalError("lost")
            return rows

        return once_lost

    def setUp(self):
        super().setUp()
        self.losing = False

    def lose(self):
        self.losing = True

    def test_a_borrow(self):
        store = self.store()
        store.release(store.register("s1", "a", 0, TTL, 4), 1)
        store.release(store.register("s2", "a", 0, TTL, 4), 2)
        self.lose()
        lease = store.acquire("b", 3, TTL, ANY, ANY)
        self.assertEqual(lease.session_id, "s2")
        self.assertEqual(store.state(ANY, ANY), PoolState(1, 0, 1, 0))
        self.assertEqual(store.release(lease, 4), "freed")

    def test_a_borrow_that_set_one_aside_sets_aside_no_more(self):
        store = self.store()
        store.release(store.register("old1", "a", 0, TTL, 4), 1)
        store.release(store.register("old2", "a", 0, TTL, 4), 2)
        self.lose()
        self.assertIsNone(store.acquire("b", 3, TTL, ANY, 10.0))  # both too old
        self.assertEqual(store.state(ANY, 10.0).draining, 2)

    def test_a_return(self):
        for retire, answer in [(False, "freed"), (True, "retired")]:
            with self.subTest(retire=retire):
                store = self.store()
                lease = store.register("s1", "a", 0, TTL, 4)
                self.lose()
                self.assertEqual(store.release(lease, 1, retire=retire), answer)
                self.losing = False

    def test_a_return_of_a_lease_taken_back_is_still_stale(self):
        store = self.store()
        lease = store.register("s1", "a", 0, TTL, 4)
        self.assertEqual(store.reap(TTL + 1, 900).expired_leases, ["s1"])
        self.lose()
        self.assertEqual(store.release(lease, TTL + 2), "stale")

    def test_a_keepers_leases(self):
        store = self.store()
        for i in range(3):
            store.release(store.register(f"s{i}", "a", 0, TTL, 4), 1 + i)
        self.lose()
        leases = store.lease_due("k", 10, TTL, ANY, ANY, 10, 2)
        self.assertEqual(sorted(lease.session_id for lease in leases), ["s1", "s2"])
        self.assertEqual(store.state(ANY, ANY), PoolState(1, 0, 2, 0))
        for lease in leases:
            self.assertEqual(store.release(lease, 11), "freed")

    def test_a_session_taken_out_to_drain(self):
        store = self.store()
        store.release(store.register("s1", "a", 0, TTL, 4), 1)
        store.release(store.register("s2", "a", 0, TTL, 4), 2)
        self.lose()
        self.assertEqual(store.pop_draining(3, ANY, 10.0), "s1")
        self.assertEqual(store.state(ANY, 10.0), PoolState(0, 1, 0, 1))

    def test_stops_due(self):
        store = self.store()
        store.release(store.register("s1", "a", 0, TTL, 4), 1, retire=True)
        self.lose()
        self.assertEqual(store.stops_due(100, 30), ["s1"])
        self.lose()
        self.assertEqual(store.stops_due(200, 0), ["s1"])  # due again at once: still once

    def test_leases_taken_back(self):
        store = self.store()
        store.register("s1", "a", 0, TTL, 4)
        self.lose()
        self.assertEqual(store.reap(TTL + 1, 900).expired_leases, ["s1"])

    def test_a_flush(self):
        store = self.store()
        store.release(store.register("s1", "a", 0, TTL, 4), 1)
        lent = store.register("s2", "a", 0, TTL, 4)
        self.lose()
        self.assertEqual(store.flush(2), ["s1"])
        self.assertEqual(store.release(lent, 3), "retired")

    def test_a_grant_taken(self):
        store = self.store()
        self.lose()
        first = store.take_grant(100.0, 1.0, 0.0)
        self.assertIsNotNone(first)
        self.losing = False
        self.assertIsNone(store.take_grant(100.0, 1.0, 0.0))  # one slot used, not two
        self.assertIsNotNone(store.take_grant(101.0, 1.0, 0.0))

    def test_a_grant_booked(self):
        store = self.store()
        store.take_grant(100.0, 1.0, 0.0)
        self.lose()
        booked = store.book_grant(100.0, 1.0, 0.0)
        self.assertEqual(booked.slot, 101.0)
        store.return_grant(booked)  # it is the latest: it goes back
        self.losing = False
        self.assertEqual(store.book_grant(100.0, 1.0, 0.0).slot, 101.0)


@needs_server
class Tables(OnPostgres, unittest.TestCase):
    def test_create_tables_may_run_again_and_in_many_processes_at_once(self):
        schema = f"pool_test_{uuid.uuid4().hex[:12]}"
        self.addCleanup(self.sql, f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        stores = [PostgresStore.from_url(URL, name="default", schema=schema) for _ in range(4)]
        self.stores += stores
        self.assertIsNone(stores[0].schema_version())  # nothing there yet
        errors = []

        def make(store):
            try:
                store.create_tables()
            except Exception as error:
                errors.append(error)

        threads = [threading.Thread(target=make, args=(store,)) for store in stores]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(30)
        self.assertEqual(errors, [])
        stores[0].create_tables()
        self.assertEqual(stores[0].schema_version(), postgres_store.SCHEMA_VERSION)
        self.assertIsNotNone(stores[1].register("s1", "a", 0, TTL, 1))

    def test_a_store_without_its_tables_fails_without_pausing(self):
        store = self.new_store(schema="pool_test_never_made")
        for _ in range(2):
            with self.assertRaises(StoreUnavailable) as caught:
                store.state(ANY, ANY)
            self.assertNotIsInstance(caught.exception, StoreBusy)
        self.assertIsNone(store._outage.try_again_at)  # it answered: nothing to wait out
        self.assertIsNone(store.schema_version())

    def test_a_schema_that_is_not_a_plain_name_is_refused(self):
        for bad in ['x"; DROP TABLE y; --', "1abc", "a-b", "", "a" * 64]:
            with self.assertRaises(ValueError):
                PostgresStore(None, name="default", schema=bad)

    def test_the_borrow_reads_an_index(self):
        store = self.new_store("agent")
        for i in range(200):
            store.release(store.register(f"s{i}", "a", 0, TTL, 500), 1 + i)
        self.sql(f'ANALYZE "{SCHEMA}".sessions')
        plan = self.sql(
            f'EXPLAIN SELECT session FROM "{SCHEMA}".sessions'
            " WHERE pool = 'agent' AND state = 'F' AND used > 0 ORDER BY used DESC LIMIT 16"
        )
        self.assertIn("sessions_by_use", " ".join(row[0] for row in plan))


@needs_server
class OnePoolPerName(OnPostgres, unittest.TestCase):
    def test_stores_on_the_same_name_are_one_pool(self):
        here, there = self.new_store("agent"), self.new_store("agent")
        here.release(here.register("s1", "a", 0, TTL, 4), 1)
        self.assertEqual(there.acquire("b", 2, TTL, ANY, ANY).session_id, "s1")
        self.assertIsNone(here.acquire("a", 3, TTL, ANY, ANY))
        self.assertEqual(here.state(ANY, ANY).leased, 1)

    def test_pools_with_different_names_do_not_mix(self):
        one, other = self.new_store("one"), self.new_store("other")
        one.release(one.register("s1", "a", 0, TTL, 1), 1)
        self.assertIsNone(other.acquire("b", 2, TTL, ANY, ANY))
        self.assertEqual(other.state(ANY, ANY).total, 0)
        self.assertIsNotNone(other.register("s1", "b", 2, TTL, 1))  # its own capacity, ids
        self.assertIsNotNone(one.take_grant(0, 60.0, 0.0))
        self.assertIsNotNone(other.take_grant(0, 60.0, 0.0))  # and its own schedule

    def test_grants_from_before_the_data_was_lost_are_not_honoured(self):
        store = self.new_store()
        old = store.take_grant(0, 60.0, 0.0)
        self.forget()
        new = store.take_grant(0, 60.0, 0.0)
        self.assertNotEqual(new.seq, old.seq)
        store.return_grant(old)
        self.assertIsNone(store.take_grant(0, 60.0, 0.0))

    def test_a_borrow_looks_past_many_sessions_too_old_to_lend(self):
        store = self.new_store()
        store.release(store.register("young", "a", 100, TTL, 99), 100)
        for i in range(40):  # more than one look's worth, all more recently used
            store.release(store.register(f"old{i}", "a", 0, TTL, 99), 101 + i)
        self.assertEqual(store.acquire("b", 200, TTL, ANY, 50).session_id, "young")
        self.assertEqual(store.state(ANY, 50).draining, 40)

    def test_sessions_too_old_to_lend_cost_a_borrow_no_extra_round_trip(self):
        store = self.new_store()
        store.release(store.register("young", "a", 100, TTL, 99), 100)
        for i in range(40):  # all more recently used than the one to lend
            store.release(store.register(f"old{i}", "a", 0, TTL, 99), 101 + i)
        statements = []
        run = store._run
        store._run = lambda method, **params: statements.append(method) or run(method, **params)
        self.assertEqual(store.acquire("b", 200, TTL, ANY, 50).session_id, "young")
        self.assertEqual(statements, ["acquire"])
        self.assertEqual(store.state(ANY, 50).draining, 40)
        self.assertIsNone(store.acquire("c", 200, TTL, ANY, 50))  # all set aside already
        self.assertEqual(store.pop_draining(200, ANY, 50), "old0")  # the least recently used


@needs_server
class Herd(OnPostgres, unittest.TestCase):
    def test_as_many_borrowers_as_free_sessions_all_get_one(self):
        store = self.new_store(max_connections=32)
        for n in (8, 32):
            with self.subTest(n=n):
                for i in range(n):
                    store.release(store.register(f"{n}-{i}", "a", 0, 3600.0, 100), 1 + i)
                got, start = [], threading.Barrier(n)

                def borrow(got=got, start=start):
                    start.wait()
                    got.append(store.acquire("b", 100, 3600.0, ANY, ANY))

                threads = [threading.Thread(target=borrow) for _ in range(n)]
                for thread in threads:
                    thread.start()
                for thread in threads:
                    thread.join(30)
                self.assertEqual(sum(lease is not None for lease in got), n)
                self.assertEqual(len({lease.session_id for lease in got if lease}), n)
                for lease in got:
                    store.release(lease, 200, retire=True)
                    store.stopped(lease.session_id)


@needs_server
class Connections(OnPostgres, unittest.TestCase):
    def test_callers_beyond_the_connection_limit_wait_for_a_connection(self):
        store = self.new_store(max_connections=2)
        errors = []

        def call():
            try:
                for _ in range(20):
                    store.state(ANY, ANY)
            except Exception as error:
                errors.append(error)

        threads = [threading.Thread(target=call) for _ in range(16)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(10)
        self.assertEqual(errors, [])

    def test_no_free_connection_is_busy_and_fails_that_call_only(self):
        store = self.new_store(max_connections=1, timeout_s=0.05)
        connections = store._lane
        with connections.connection(5), self.assertRaises(StoreBusy):
            store.state(ANY, ANY)
        store.state(ANY, ANY)  # at once, not after retry_after_s

    def test_a_return_does_not_queue_behind_borrows(self):
        store = self.new_store(max_connections=2, timeout_s=0.05)
        lease = store.register("s-1", "me", 1000.0, 60.0, 10)
        with store._lane.connection(5), store._lane.connection(5):
            with self.assertRaises(StoreBusy):
                store.state(ANY, ANY)
            self.assertEqual(store.release(lease, 1001.0), "freed")
            store.stopped("s-2")

    def test_closing_the_store_closes_both_pools(self):
        store = self.new_store()
        store.close()
        self.assertTrue(store._lane.pool.closed and store._returns_lane.pool.closed)
        self.stores.remove(store)

    def test_a_store_given_its_own_pool_works(self):
        pool = psycopg_pool.ConnectionPool(
            URL, kwargs={"autocommit": True}, min_size=1, max_size=2, open=True
        )
        self.addCleanup(pool.close)
        self.names.add("given")
        store = PostgresStore(pool, name="given", schema=SCHEMA)
        lease = store.register("s-1", "me", 1000.0, 60.0, 10)
        self.assertEqual(store.release(lease, 1001.0), "freed")

    def test_timeouts_go_in_the_startup_packet_not_in_a_set(self):
        store = self.new_store(timeout_s=0.4)
        with store._lane.connection(5) as conn:
            timeouts = conn.execute(
                "SELECT current_setting('statement_timeout'), current_setting('lock_timeout')"
            ).fetchone()
        self.assertEqual(timeouts, ("400ms", "80ms"))

    def test_a_slow_statement_is_cut_off(self):
        store = self.new_store(timeout_s=0.2, outage_pause_s=60)
        with store._lane.connection(5) as conn, self.assertRaises(psycopg.errors.QueryCanceled):
            conn.execute("SELECT pg_sleep(2)")

    def test_a_statement_the_server_never_answers_is_cut_at_the_deadline(self):
        # No server-side timeout here, as behind RDS Proxy: only the store's deadline.
        store = self.new_store(timeout_s=0.2, outage_pause_s=60, server_timeouts=False)
        store._sql["state"] = "SELECT pg_sleep(5)"
        started = time.monotonic()
        with self.assertRaises(StoreUnavailable) as caught:
            store.state(ANY, ANY)
        self.assertLess(time.monotonic() - started, 0.2 + postgres_store._SLACK_S + 0.2)
        self.assertNotIsInstance(caught.exception, StoreBusy)
        store._outage.try_again_at = None
        self.assertEqual(store.lead("k", 0, 30.0), True)  # its pool goes on

    def test_postgres_down_turns_callers_away_for_a_moment(self):
        store = PostgresStore.from_url(NOBODY_LISTENS, name="nobody", timeout_s=0.05)
        self.addCleanup(store.close)
        with self.assertRaises(StoreUnavailable) as caught:
            store.state(ANY, ANY)
        self.assertNotIsInstance(caught.exception, StoreBusy)
        with self.assertRaisesRegex(StoreUnavailable, "a moment ago"):
            store.state(ANY, ANY)


class Unplugged:
    """A real pool whose connections fail every statement, as broken ones, while down."""

    def __init__(self, pool):
        self.pool, self.down = pool, False
        self.max_size = pool.max_size

    def getconn(self, timeout=None):
        conn = self.pool.getconn(timeout)
        if self.down:
            conn.close()  # broken from here on, as after a lost connection
        return conn

    def __getattr__(self, name):
        return getattr(self.pool, name)


@needs_server
class AfterAnOutage(OnPostgres, unittest.TestCase):
    def test_sessions_returned_while_postgres_was_away_are_lent_again(self):
        inner = psycopg_pool.ConnectionPool(
            URL, kwargs={"autocommit": True}, min_size=1, max_size=4, open=True
        )
        self.addCleanup(inner.close)
        pool_of_connections = Unplugged(inner)
        self.names.add("p")
        store = PostgresStore(pool_of_connections, name="p", schema=SCHEMA, outage_pause_s=0.05)
        pool, _, runtime = make(capacity=10, clock=REAL_TIME, store=store)
        leases = [pool.acquire() for _ in range(9)]
        pool_of_connections.down = True
        for lease in leases:
            pool.release(lease)
        self.assertEqual(pool.stats.store_errors, 9)
        pool_of_connections.down = False
        time.sleep(0.1)
        again = [pool.acquire() for _ in range(9)]
        self.assertEqual([x.reused for x in again], [False] + [True] * 8)
        self.assertEqual(runtime.stopped, [])
        for lease in again:
            pool.release(lease)
        self.assertEqual(pool.state(), PoolState(free=10, draining=0, leased=0, stopping=0))


@needs_server
class ManyProcesses(OnPostgres, unittest.TestCase):
    """Separate processes on one database: what the store is for."""

    def together(self, mode, name, *args, processes=4):
        self.names.add(name)
        with tempfile.TemporaryDirectory() as folder:
            command = [sys.executable, WORKER, mode, URL, SCHEMA, name, folder]
            workers = [
                subprocess.Popen(
                    command + [str(a) for a in args], stdout=subprocess.PIPE, stderr=subprocess.PIPE
                )
                for _ in range(processes)
            ]
            try:
                deadline = time.monotonic() + 30
                while sum(f.startswith("ready-") for f in os.listdir(folder)) < processes:
                    failed = [w for w in workers if w.poll() is not None]
                    if failed or time.monotonic() > deadline:
                        self.fail(f"workers did not start: {[w.stderr.read() for w in failed]}")
                    time.sleep(0.01)
                open(os.path.join(folder, "go"), "w").close()
                out = [w.communicate(timeout=90) for w in workers]
            finally:
                for w in workers:
                    if w.poll() is None:
                        w.kill()
                    w.stdout.close()
                    w.stderr.close()
        self.assertEqual([w.returncode for w in workers], [0] * processes, [e for _, e in out])
        return [json.loads(stdout) for stdout, _ in out]

    def test_processes_never_hold_the_same_session_at_once(self):
        store = self.new_store("agent")
        for i in range(3):  # fewer sessions than processes: they have to take turns
            store.release(store.register(f"s{i}", "setup", time.time(), TTL, 3), time.time())
        results = self.together("borrow", "agent", 300)
        self.assertEqual([(r["shared"], r["stale"]) for r in results], [(0, 0)] * 4)
        self.assertTrue(all(r["borrowed"] > 0 for r in results), results)
        state = store.state(ANY, ANY)
        self.assertEqual((state.free, state.leased, state.stopping), (3, 0, 0))

    def test_processes_together_stay_within_capacity(self):
        results = self.together("register", "agent", 150, 3, processes=6)
        self.assertTrue(all(r["won"] > 0 for r in results), results)
        self.assertLessEqual(max(r["most"] for r in results), 3)
        [(held,)] = self.sql(f'SELECT held FROM "{SCHEMA}".pools WHERE pool = %s', "agent")
        self.assertEqual((held, self.new_store("agent").state(ANY, ANY).total), (0, 0))

    def test_processes_keep_one_rate_of_new_sessions_between_them(self):
        every, at_once, seconds = 0.05, 5, 1.0
        results = self.together("grants", "agent", seconds, every, at_once, processes=3)
        slots = sorted(slot for r in results for slot in r["slots"])
        self.assertTrue(all(r["slots"] for r in results), results)
        gaps = [later - earlier for earlier, later in itertools.pairwise(slots)]
        self.assertGreaterEqual(min(gaps), every - 1e-6)
        self.assertGreater(len(slots), at_once)

    def test_keepers_in_every_process_keep_min_free_once_between_them(self):
        results = self.together("keep", "agent", 1.5, 5)
        self.assertEqual(sum(r["prewarmed"] for r in results), 5, results)
        self.assertTrue(all(r["stopped"] for r in results), results)
        self.assertEqual(self.new_store("agent").state(ANY, ANY).free, 5)
        rows = self.sql(f'SELECT leader FROM "{SCHEMA}".pools WHERE pool = %s', "agent")
        self.assertEqual(rows, [(None,)])  # the last to lead handed the lead over

    def test_a_lease_whose_process_died_is_taken_back_and_its_session_stopped(self):
        [dead] = self.together("crash", "agent", 0.5, processes=1)
        store = self.new_store("agent")
        pool, _, runtime = make(capacity=2, clock=REAL_TIME, store=store)
        lease = pool.acquire()
        self.assertNotEqual(lease.session_id, dead["session"])
        pool.release(lease)
        deadline = time.monotonic() + 10
        while dead["session"] not in runtime.stopped and time.monotonic() < deadline:
            pool.housekeep()
            time.sleep(0.05)
        self.assertEqual(runtime.stopped, [dead["session"]])
        state = store.state(ANY, ANY)
        self.assertEqual((state.free, state.leased, state.stopping), (1, 0, 0))
        late = Lease(dead["session"], dead["token"], "gone", 0.0, False)
        self.assertEqual(store.release(late, time.time()), "stale")


if __name__ == "__main__":
    unittest.main()
