"""One keeper at a time: every process may run a Keeper, only the one that leads keeps."""

from __future__ import annotations

import threading
import unittest

from agentcore_session_pool import Keeper, MemoryStore, StoreUnavailable
from support import Clock, FakeRuntime, make

WARM = {"min_free": 2}


def two_processes(store=None, min_free=2):
    """Two pools on one store, as two processes on one Redis, on the same clock."""
    store = store or MemoryStore()
    clock = Clock()
    a = make(capacity=6, clock=clock, store=store, keep_warm={"min_free": min_free})[0]
    b = make(capacity=6, clock=clock, store=store, keep_warm={"min_free": min_free})[0]
    return a, b, clock


class OneKeeperAtATime(unittest.TestCase):
    def test_only_the_keeper_that_leads_keeps_sessions_warm(self):
        a, b, _ = two_processes()

        self.assertTrue(Keeper(a).tick())
        self.assertFalse(Keeper(b).tick())

        self.assertEqual((a.stats.prewarmed, b.stats.prewarmed), (2, 0))
        self.assertEqual(b.runtime.pinged, [])
        self.assertEqual(a.state().free, 2)

    def test_the_leader_keeps_its_lead_from_tick_to_tick(self):
        a, b, clock = two_processes()
        ka, kb = Keeper(a), Keeper(b)
        for _ in range(20):
            clock.advance(5)
            self.assertEqual((ka.tick(), kb.tick()), (True, False))

    def test_another_keeper_takes_over_once_the_leaders_lead_runs_out(self):
        a, b, clock = two_processes()
        ka, kb = Keeper(a, lead_ttl_s=30), Keeper(b, lead_ttl_s=30)
        self.assertTrue(ka.tick())  # then a's process dies
        clock.advance(29)
        self.assertFalse(kb.tick())
        clock.advance(1)
        self.assertTrue(kb.tick())
        self.assertFalse(ka.tick())

    def test_a_keeper_that_stops_hands_over_at_once(self):
        a, b, _ = two_processes()
        ka = Keeper(a, lead_ttl_s=60)
        ka.start(tick_s=0.01)
        while a.stats.prewarmed < 2:
            threading.Event().wait(0.005)

        self.assertTrue(ka.stop(timeout=2))

        self.assertFalse(ka.leading)
        self.assertTrue(Keeper(b).tick())

    def test_a_keeper_runs_once_at_a_time(self):
        keeper = Keeper(make()[0])
        keeper.start(tick_s=0.01)
        self.addCleanup(keeper.stop)
        with self.assertRaises(RuntimeError):
            keeper.start(tick_s=0.01)

    def test_a_stopped_keeper_can_start_again(self):
        keeper = Keeper(make()[0])
        keeper.start(tick_s=0.01)
        self.assertTrue(keeper.stop(timeout=2))
        keeper.start(tick_s=0.01)
        self.assertTrue(keeper.stop(timeout=2))
        self.assertTrue(keeper.stop(timeout=2))  # nothing left to stop

    def test_keepers_with_one_name_share_one_lead(self):
        # A function with a concurrency of 1: the keeper in a new environment carries
        # on at once from one whose tick was cut off, without waiting for its lead.
        a, b, _ = two_processes()
        self.assertTrue(Keeper(a, name="lambda").tick())
        self.assertTrue(Keeper(b, name="lambda").tick())
        self.assertFalse(Keeper(b).tick())

    def test_leading_says_how_the_latest_tick_went(self):
        a, b, _ = two_processes()
        ka, kb = Keeper(a), Keeper(b)
        self.assertEqual((ka.leading, kb.leading), (False, False))
        with self.assertLogs("agentcore_session_pool.keeper", level="INFO") as logs:
            ka.tick()
            kb.tick()
        self.assertEqual((ka.leading, kb.leading), (True, False))
        self.assertEqual(len(logs.output), 1)  # only a change is logged
        self.assertIn("now leads", logs.output[0])

    def test_a_forked_child_does_not_share_its_parents_lead(self):
        for name in (None, "service"):  # not even a keeper given a name: e.g. gunicorn --preload
            with self.subTest(name=name):
                a, _, _ = two_processes()
                keeper = Keeper(a, name=name)
                self.assertTrue(keeper.tick())
                keeper._reset_after_fork()  # what os.fork() does to it in the child
                self.assertFalse(keeper.tick())


class LosingTheLeadMidTick(unittest.TestCase):
    class Usurped(MemoryStore):
        """Another keeper takes over after this many leads."""

        def __init__(self, leads=float("inf")):
            super().__init__()
            self.leads = leads

        def lead(self, holder, now, ttl_s):
            self.leads -= 1
            return self.leads >= 0 and super().lead(holder, now, ttl_s)

    def test_no_new_session_is_started_once_the_lead_is_lost(self):
        store = self.Usurped(leads=2)  # the tick's own, and one more
        pool, _, _ = make(capacity=6, store=store, keep_warm={"min_free": 4})

        self.assertTrue(Keeper(pool).tick())

        self.assertEqual(pool.stats.prewarmed, 1)
        self.assertEqual(pool.state().leased, 0)

    def test_sessions_leased_for_a_ping_are_pinged_even_if_the_lead_is_lost(self):
        # Given back unpinged, they would count as just used and be lent as warm
        # after the runtime had let them go.
        store = self.Usurped()
        pool, clock, runtime = make(capacity=6, store=store, keep_warm={"min_free": 3})
        keeper = Keeper(pool)
        keeper.tick()  # three warm sessions
        clock.advance(800)  # all three due for a ping
        runtime.pinged.clear()
        store.leads = 2

        keeper.tick()

        self.assertEqual(len(runtime.pinged), 3)
        self.assertEqual((pool.state().free, pool.state().leased), (3, 0))

    def test_a_store_that_misses_a_recreated_session_does_not_cost_the_session(self):
        class Forgetful(MemoryStore):
            def mark_recreated(self, session_id, now):
                raise StoreUnavailable("redis blinked")

        pool, clock, runtime = make(capacity=6, store=Forgetful(), keep_warm={"min_free": 1})
        keeper = Keeper(pool)
        keeper.tick()
        clock.advance(800)
        runtime.ping_cold = True  # the ping found it on a new microVM

        keeper.tick()

        self.assertEqual((pool.state().free, pool.stats.store_errors), (1, 1))
        self.assertEqual(runtime.stopped, [])

    def test_a_store_that_stops_answering_mid_tick_leaves_no_session_leased(self):
        class Blinks(MemoryStore):
            leads = 0

            def lead(self, holder, now, ttl_s):
                Blinks.leads += 1
                if Blinks.leads == 3:
                    raise StoreUnavailable("redis blinked")
                return super().lead(holder, now, ttl_s)

        pool, _, _ = make(capacity=6, store=Blinks(), keep_warm={"min_free": 4})

        self.assertTrue(Keeper(pool).tick())

        self.assertEqual((pool.stats.prewarmed, pool.stats.store_errors), (1, 1))
        self.assertEqual(pool.state().leased, 0)

    def test_a_return_the_store_misses_is_made_once_it_answers(self):
        class MissesOne(MemoryStore):
            missed = False

            def release(self, lease, now, retire=False):
                if not MissesOne.missed:
                    MissesOne.missed = True
                    raise StoreUnavailable("redis blinked")
                return super().release(lease, now, retire)

        pool, _, _ = make(capacity=6, store=MissesOne(), keep_warm={"min_free": 2})
        Keeper(pool).tick()
        self.assertEqual(pool.state().leased, 1)  # its return is owed

        pool.housekeep()

        self.assertEqual((pool.state().free, pool.state().leased), (2, 0))


class Pings(unittest.TestCase):
    class Unwell(FakeRuntime):
        def ping(self, session_id):
            raise ConnectionError("no answer")

    def test_a_session_that_fails_its_ping_is_stopped(self):
        for when in ("new", "kept warm"):
            with self.subTest(when=when):
                runtime = FakeRuntime() if when == "kept warm" else self.Unwell()
                pool, clock, _ = make(capacity=6, runtime=runtime, keep_warm={"min_free": 1})
                keeper = Keeper(pool)
                keeper.tick()
                first = runtime.stopped[0] if runtime.stopped else runtime.pinged[0]
                if when == "kept warm":
                    runtime.ping = self.Unwell().ping
                    clock.advance(800)
                    keeper.tick()  # then a new one to take its place, whose ping fails too
                self.assertEqual(runtime.stopped[0], first)
                self.assertEqual(pool.state().leased, 0)

    def test_failed_pings_are_counted_and_logged_once_in_a_while(self):
        runtime = self.Unwell()
        pool, clock, _ = make(capacity=6, runtime=runtime, keep_warm={"min_free": 1})
        keeper = Keeper(pool)
        with self.assertLogs("agentcore_session_pool.keeper", "WARNING") as logs:
            for _ in range(3):
                keeper.tick()  # each starts a session whose ping fails
            clock.advance(30)
            keeper.tick()
        self.assertEqual(pool.stats.ping_errors, 4)
        self.assertEqual(len(logs.output), 2)  # the first, and one 30 s later for the rest
        self.assertIn("could not ping 1 session(s)", logs.output[0])
        self.assertIn("could not ping 3 session(s)", logs.output[1])
        self.assertIn("no answer", logs.output[1])

    def test_stop_says_when_a_tick_is_still_going(self):
        class Slow(FakeRuntime):
            def ping(self, session_id):
                threading.Event().wait(0.3)
                return super().ping(session_id)

        keeper = Keeper(make(runtime=Slow(), keep_warm={"min_free": 1})[0])
        keeper.start(tick_s=0.01)
        while not keeper.leading:  # it leads, then pings for 0.3 s
            threading.Event().wait(0.001)
        self.assertFalse(keeper.stop(timeout=0.01))
        self.assertTrue(keeper.stop(timeout=2))


class Settings(unittest.TestCase):
    def test_a_lead_must_last(self):
        pool, _, _ = make()
        for bad in (0, -1, float("nan")):
            with self.subTest(lead_ttl_s=bad), self.assertRaises(ValueError):
                Keeper(pool, lead_ttl_s=bad)

    def test_a_lead_must_outlast_two_ticks(self):
        # Shorter, and the lead lapses between ticks: keepers take turns at random.
        keeper = Keeper(make()[0], lead_ttl_s=30)
        with self.assertRaises(ValueError):
            keeper.start(tick_s=16)
        with self.assertRaises(ValueError):
            keeper.run(threading.Event(), tick_s=0)

    def test_handing_over_on_a_store_that_is_down_only_logs(self):
        class Down(MemoryStore):
            def resign(self, holder):
                raise StoreUnavailable("redis is down")

        keeper = Keeper(make(store=Down())[0])
        with self.assertLogs("agentcore_session_pool.keeper", level="WARNING"):
            keeper.resign()

    def test_a_store_that_is_down_fails_the_tick(self):
        # Callers that run tick() themselves, e.g. on a schedule, must see the outage.
        class Down(MemoryStore):
            def lead(self, holder, now, ttl_s):
                raise StoreUnavailable("redis is down")

        pool, _, _ = make(store=Down(), keep_warm=WARM, runtime=FakeRuntime())
        with self.assertRaises(StoreUnavailable):
            Keeper(pool).tick()
        self.assertEqual(pool.stats.prewarmed, 0)


if __name__ == "__main__":
    unittest.main()
