"""Behaviour under load: housekeeping without a keeper, no lock around store I/O,
background stops, a cap on waiters, the new-session rate limit, an O(1) store."""

from __future__ import annotations

import contextlib
import gc
import itertools
import os
import threading
import time
import unittest
import weakref
from unittest import mock

from agentcore_session_pool import (
    ConfigError,
    Keeper,
    MemoryStore,
    PoolExhausted,
    StoreBusy,
    StoreUnavailable,
    from_dict,
)
from agentcore_session_pool import background as background_module
from agentcore_session_pool.background import Background
from agentcore_session_pool.limits import RateLimiter
from agentcore_session_pool.pool import STOP_RETRY_S
from support import IDLE, REAL_TIME, Clock, FakeRuntime, make

NO_LIMIT = {"max_new_sessions_per_s": None}


def limited(rate, burst=1):
    return {"max_new_sessions_per_s": rate, "new_session_burst": burst}


def until(condition, timeout=10.0):
    """Wait for something another thread is about to do, without guessing how long."""
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.002)
    return True


class SlowStore(MemoryStore):
    """A store whose every borrow costs a network round trip. Records how many
    borrows were in flight at once."""

    def __init__(self, delay):
        super().__init__()
        self.delay = delay
        self.in_flight = self.peak = 0
        self._count = threading.Lock()

    def acquire(self, *a, **k):
        with self._count:
            self.in_flight += 1
            self.peak = max(self.peak, self.in_flight)
        time.sleep(self.delay)
        with self._count:
            self.in_flight -= 1
        return super().acquire(*a, **k)


class CountingStore(MemoryStore):
    def __init__(self, fail_reap=False):
        super().__init__()
        self.reaps = self.acquires = 0
        self.fail_reap = fail_reap

    def acquire(self, *a, **k):
        self.acquires += 1
        return super().acquire(*a, **k)

    def reap(self, now, idle_timeout_s):
        self.reaps += 1
        if self.fail_reap:
            raise StoreUnavailable("redis is down")
        return super().reap(now, idle_timeout_s)


class HousekeepingWithoutKeeper(unittest.TestCase):
    def test_expired_lease_is_taken_back_by_a_later_borrow(self):
        pool, clock, rt = make()
        a = pool.try_acquire()
        clock.advance(121)  # the holder died: its lease ran out
        b = pool.try_acquire()
        self.assertEqual(rt.stopped, [a.session_id])
        self.assertEqual(pool.stats.lease_expired, 1)
        self.assertNotEqual(b.session_id, a.session_id)

    def test_reclaimed_sessions_are_forgotten_by_a_later_borrow(self):
        pool, clock, _ = make()
        pool.release(pool.try_acquire())
        clock.advance(IDLE + 1)
        pool.try_acquire()
        self.assertEqual(pool.stats.idle_expired, 1)

    def test_runs_at_most_once_per_interval(self):
        store = CountingStore()
        pool, clock, _ = make(store=store, pool={"housekeeping_interval_s": 5})
        for _ in range(10):
            pool.release(pool.try_acquire())
        self.assertEqual(store.reaps, 0)  # nothing is due right after start
        clock.advance(5)
        for _ in range(10):
            pool.release(pool.try_acquire())
        self.assertEqual(store.reaps, 1)

    def test_a_failing_pass_does_not_fail_the_borrow(self):
        store = CountingStore(fail_reap=True)
        pool, clock, _ = make(store=store)
        clock.advance(5)
        self.assertIsNotNone(pool.try_acquire())
        self.assertEqual(pool.stats.housekeeping_errors, 1)

    def test_still_runs_after_the_clock_steps_back(self):
        store = CountingStore()
        pool, clock, _ = make(store=store)
        clock.advance(-100)
        pool.try_acquire()
        self.assertEqual(store.reaps, 1)

    def test_keeper_tick_still_forces_a_pass(self):
        store = CountingStore()
        pool, _, _ = make(store=store)
        Keeper(pool).tick()
        self.assertEqual(store.reaps, 1)


class NoLockAroundStoreCalls(unittest.TestCase):
    def test_borrows_reach_the_store_in_parallel(self):
        delay, n = 0.05, 8
        pool, _, _ = make(capacity=n, store=SlowStore(delay))
        barrier = threading.Barrier(n)
        got = []

        def borrow():
            barrier.wait()
            got.append(pool.acquire(timeout=5))

        store = pool.store
        threads = [threading.Thread(target=borrow) for _ in range(n)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertGreater(store.peak, 1)  # a lock around store calls keeps this at 1
        self.assertEqual(len({lease.session_id for lease in got}), n)

    def test_saturation_callback_runs_at_most_once_per_second(self):
        pool, clock, _ = make(capacity=1)
        seen = []
        pool.on_saturated(seen.append)
        pool.try_acquire()
        for _ in range(5):
            self.assertIsNone(pool.try_acquire())
        self.assertEqual((pool.stats.saturated, len(seen)), (5, 1))
        clock.advance(1)
        pool.try_acquire()
        self.assertEqual(len(seen), 2)


class BackgroundStops(unittest.TestCase):
    def test_release_does_not_wait_for_stop(self):
        class SlowStop(FakeRuntime):
            def stop(self, session_id):
                time.sleep(0.3)
                super().stop(session_id)

        pool, _, rt = make(runtime=SlowStop(), background_threads=1)
        lease = pool.try_acquire()
        t0 = time.monotonic()
        pool.release(lease, healthy=False)
        self.assertLess(time.monotonic() - t0, 0.1)
        self.assertTrue(pool.join(timeout=2))
        self.assertEqual(rt.stopped, [lease.session_id])
        self.assertEqual(pool.stats.stopped, 1)

    def test_join_times_out_while_work_is_pending(self):
        gate = threading.Event()

        class Stuck(FakeRuntime):
            def stop(self, session_id):
                gate.wait(2)

        pool, _, _ = make(runtime=Stuck(), background_threads=1)
        pool.release(pool.try_acquire(), healthy=False)
        self.assertFalse(pool.join(timeout=0.05))
        gate.set()
        self.assertTrue(pool.join(timeout=2))

    def test_a_session_being_stopped_keeps_its_slot(self):
        # Until StopRuntimeSession is done the microVM is alive at AWS, and capacity
        # is what keeps the account under its quota.
        gate = threading.Event()

        class Stuck(FakeRuntime):
            def stop(self, session_id):
                gate.wait(2)

        pool, _, _ = make(capacity=1, runtime=Stuck(), background_threads=1)
        pool.release(pool.try_acquire(), healthy=False)
        self.assertIsNone(pool.try_acquire())
        gate.set()
        self.assertTrue(pool.join(timeout=2))
        self.assertIsNotNone(pool.try_acquire())

    def test_a_waiter_gets_the_slot_once_the_stop_is_done(self):
        class SlowStop(FakeRuntime):
            def stop(self, session_id):
                time.sleep(0.1)

        pool, _, _ = make(capacity=1, runtime=SlowStop(), background_threads=1)
        pool.release(pool.try_acquire(), healthy=False)
        self.assertFalse(pool.acquire(timeout=2).reused)

    def test_flush_waits_for_its_stops(self):
        class SlowStop(FakeRuntime):
            def stop(self, session_id):
                time.sleep(0.05)
                super().stop(session_id)

        pool, _, rt = make(runtime=SlowStop(), background_threads=1)
        leases = [pool.try_acquire() for _ in range(3)]
        for lease in leases:
            pool.release(lease)
        self.assertEqual(pool.flush(), 3)
        self.assertEqual(len(rt.stopped), 3)

    def test_overflow_stops_do_not_take_a_slot(self):
        gate = threading.Event()

        class Stuck(FakeRuntime):
            def stop(self, session_id):
                gate.wait(2)

        pool, _, _ = make(
            capacity=1, runtime=Stuck(), background_threads=1, pool={"on_exhausted": "overflow"}
        )
        held = pool.acquire()
        pool.release(pool.acquire(timeout=0.01))  # an overflow session, stopping in the background
        pool.release(held)
        self.assertTrue(pool.try_acquire().reused)
        gate.set()


class StopsOwed(unittest.TestCase):
    """A pooled session that left lending holds its slot until it is known to be gone."""

    LOG = "agentcore_session_pool.pool"

    class NeverStops(FakeRuntime):
        def stop(self, session_id):
            raise PermissionError("not authorized to perform StopRuntimeSession")

    def test_a_failed_stop_says_why(self):
        # A stop that can never work (a missing permission) fills the pool with sessions
        # waiting to be stopped: the log has to show the cause.
        pool, _, _ = make(capacity=1, runtime=self.NeverStops())
        with self.assertLogs(self.LOG, "WARNING") as logs:
            pool.release(pool.try_acquire(), healthy=False)
        self.assertEqual(len(logs.records), 1)
        self.assertIn("StopRuntimeSession", logs.output[0])
        self.assertIn("1 session", logs.output[0])

    def test_many_failed_stops_do_not_flood_the_log(self):
        pool, clock, _ = make(capacity=50, runtime=self.NeverStops())
        leases = [pool.try_acquire() for _ in range(50)]
        with self.assertLogs(self.LOG, "WARNING") as logs:
            for lease in leases[:20]:
                pool.release(lease, healthy=False)
        self.assertEqual(len(logs.records), 1)  # the first; the other 19 are only counted
        clock.advance(STOP_RETRY_S)
        with self.assertLogs(self.LOG, "WARNING") as logs:
            pool.release(leases[20], healthy=False)
        self.assertIn("20 session", logs.output[0])  # 19 not yet reported, and this one
        self.assertEqual(pool.stats.stop_errors, 21)

    def test_giving_up_on_a_stop_is_reported(self):
        pool, clock, _ = make(capacity=1, runtime=self.NeverStops())
        with self.assertLogs(self.LOG, "WARNING"):
            pool.release(pool.try_acquire(), healthy=False)
        clock.advance(IDLE)
        with self.assertLogs(self.LOG, "WARNING") as logs:
            pool.housekeep()
        self.assertIn("gave up stopping 1 session", logs.output[0])
        self.assertEqual(pool.stats.stops_abandoned, 1)

    def test_a_failed_stop_keeps_the_slot_and_is_made_again(self):
        class FailsOnce(FakeRuntime):
            def stop(self, session_id):
                if not self.stopped:
                    self.stopped.append("failed")
                    raise OSError("network")
                super().stop(session_id)

        pool, clock, rt = make(capacity=1, runtime=FailsOnce())
        broken = pool.try_acquire()
        pool.release(broken, healthy=False)
        self.assertEqual((pool.stats.stop_errors, pool.state().stopping), (1, 1))
        self.assertEqual(pool.snapshot()["stopping"], 1)
        self.assertIsNone(pool.try_acquire())  # still alive at the runtime
        clock.advance(STOP_RETRY_S - 1)
        pool.housekeep()
        self.assertEqual(pool.state().stopping, 1)  # not yet time to try again
        clock.advance(1)
        pool.housekeep()
        self.assertEqual(rt.stopped, ["failed", broken.session_id])
        self.assertEqual((pool.stats.stopped, pool.state().total), (1, 0))
        self.assertIsNotNone(pool.try_acquire())

    def test_a_stop_that_never_works_is_left_to_the_idle_timeout(self):
        class Down(FakeRuntime):
            def stop(self, session_id):
                raise OSError("network")

        pool, clock, _ = make(capacity=1, runtime=Down())
        pool.release(pool.try_acquire(), healthy=False)
        clock.advance(IDLE - 1)
        pool.housekeep()
        self.assertEqual((pool.state().stopping, pool.stats.stops_abandoned), (1, 0))
        clock.advance(1)  # idle since it left lending: the runtime has reclaimed it
        pool.housekeep()
        self.assertEqual((pool.state().total, pool.stats.stops_abandoned), (0, 1))
        self.assertIsNotNone(pool.try_acquire())

    def test_a_stop_its_process_never_made_is_made_by_another(self):
        store, clock = MemoryStore(), Clock()
        pool, _, rt = make(store=store, clock=clock)
        orphan = store.register("o" * 33, "a process that died", clock.t, 120, 3)
        store.release(orphan, clock.t, retire=True)  # ...before it could stop this one
        pool.housekeep()
        self.assertEqual(rt.stopped, [])  # that process may still be at it
        clock.advance(STOP_RETRY_S)
        pool.housekeep()
        self.assertEqual(rt.stopped, [orphan.session_id])
        self.assertEqual(pool.state().total, 0)

    def test_pools_on_one_store_count_each_others_stops(self):
        gate = threading.Event()

        class Stuck(FakeRuntime):
            def stop(self, session_id):
                gate.wait(5)

        store, clock = MemoryStore(), Clock()
        first, _, _ = make(
            capacity=1, store=store, clock=clock, runtime=Stuck(), background_threads=1
        )
        second, _, _ = make(capacity=1, store=store, clock=clock)
        first.release(first.try_acquire(), healthy=False)  # its stop is under way
        self.assertIsNone(second.try_acquire())  # one session is all the two may have
        gate.set()
        self.assertTrue(first.join(5))
        self.assertIsNotNone(second.try_acquire())

    def test_a_stop_still_queued_here_is_not_queued_again(self):
        gate = threading.Event()

        class Slow(FakeRuntime):
            def stop(self, session_id):
                gate.wait(5)
                super().stop(session_id)

        pool, clock, rt = make(capacity=3, runtime=Slow(), background_threads=1)
        for lease in [pool.try_acquire() for _ in range(3)]:
            pool.release(lease)
        self.assertEqual(pool.flush(timeout=0.01), 3)  # one stop running, two behind it
        for _ in range(3):
            clock.advance(STOP_RETRY_S)
            pool.housekeep()  # the store offers them again: nobody reported back yet
        gate.set()
        self.assertTrue(pool.join(5))
        self.assertEqual(len(rt.stopped), 3)
        self.assertEqual(pool.state().total, 0)

    def test_a_stop_given_up_wakes_a_waiter(self):
        class Down(FakeRuntime):
            def stop(self, session_id):
                raise OSError("network")

        pool, clock, _ = make(capacity=1, runtime=Down())
        pool.release(pool.try_acquire(), healthy=False)
        got = []
        waiter = threading.Thread(target=lambda: got.append(pool.acquire(timeout=5)))
        waiter.start()
        while pool.waiting == 0:
            time.sleep(0.001)
        clock.advance(IDLE)
        pool.housekeep()
        waiter.join(0.3)  # sooner than a waiter would look again by itself
        self.assertEqual(len(got), 1)

    def test_one_failing_step_does_not_lose_what_housekeeping_already_did(self):
        class NoRetries(MemoryStore):
            def stops_due(self, now, retry_after_s):
                raise StoreUnavailable("redis is down")

        class Down(FakeRuntime):
            def stop(self, session_id):
                raise OSError("network")

        pool, clock, _ = make(capacity=1, store=NoRetries(), runtime=Down())
        pool.release(pool.try_acquire(), healthy=False)
        clock.advance(IDLE)
        with self.assertRaises(StoreUnavailable):
            pool.housekeep()
        self.assertEqual((pool.stats.stops_abandoned, pool.state().total), (1, 0))

    def test_a_store_outage_while_reporting_a_stop_is_made_up_later(self):
        class Flaky(MemoryStore):
            down = True

            def stopped(self, session_id):
                if self.down:
                    raise StoreUnavailable("redis is down")
                super().stopped(session_id)

        store = Flaky()
        pool, clock, rt = make(capacity=1, store=store)
        broken = pool.try_acquire()
        pool.release(broken, healthy=False)
        self.assertEqual((pool.stats.store_errors, pool.state().stopping), (1, 1))
        store.down = False
        clock.advance(STOP_RETRY_S)
        pool.housekeep()
        self.assertEqual(rt.stopped, [broken.session_id] * 2)  # asked again: it is gone
        self.assertEqual(pool.state().total, 0)


class ReadingAStoreThatIsDown(unittest.TestCase):
    """state() and snapshot() answer during a store outage, like everything else."""

    LOG = "agentcore_session_pool.pool"

    class Down(MemoryStore):
        error: Exception = StoreUnavailable("redis is down")

        def snapshot(self, idle_cutoff, age_cutoff):
            raise self.error

    def test_state_is_none_and_the_outage_is_counted_and_logged(self):
        pool, _, _ = make(store=self.Down())

        with self.assertLogs(self.LOG, level="WARNING") as logs:
            self.assertIsNone(pool.state())

        self.assertEqual(pool.stats.store_errors, 1)
        self.assertIn("redis is down", logs.output[0])

    def test_snapshot_keeps_what_the_pool_knows_itself(self):
        pool, _, _ = make(capacity=4, store=self.Down())

        with self.assertLogs(self.LOG, level="WARNING"):
            snap = pool.snapshot()

        self.assertEqual((snap["capacity"], snap["waiting"], snap["store_errors"]), (4, 0, 1))
        for gone in ("free", "draining", "leased", "stopping", "saturation"):
            self.assertNotIn(gone, snap)

    def test_anything_but_an_outage_is_still_raised(self):
        # A bug in a store must not look like an outage.
        class Broken(self.Down):
            error = TypeError("bug")

        pool, _, _ = make(store=Broken())

        with self.assertRaises(TypeError):
            pool.state()
        self.assertEqual(pool.stats.store_errors, 0)


class BackgroundQueue(unittest.TestCase):
    def setUp(self):
        self.saved = background_module.MAX_PENDING, background_module.IDLE_EXIT_S

    def tearDown(self):
        background_module.MAX_PENDING, background_module.IDLE_EXIT_S = self.saved

    def test_a_full_queue_makes_the_caller_do_the_work(self):
        background_module.MAX_PENDING = 1
        gate, ran = threading.Event(), []
        bg = Background(threads=1)
        bg.submit(lambda: gate.wait(2))  # occupies the worker
        deadline = time.monotonic() + 1
        while bg._queue.qsize() and time.monotonic() < deadline:  # until the worker took it
            time.sleep(0.005)
        bg.submit(lambda: ran.append("queued"))
        bg.submit(lambda: ran.append(threading.current_thread().name))  # queue full: inline
        self.assertEqual(ran, [threading.current_thread().name])
        gate.set()
        self.assertTrue(bg.join(2))
        self.assertEqual(len(ran), 2)

    def test_a_discarded_pool_is_freed(self):
        pool, _, _ = make(background_threads=1)
        pool.release(pool.try_acquire(), healthy=False)  # starts a worker thread
        self.assertTrue(pool.join(2))
        ref = weakref.ref(pool)
        del pool
        gc.collect()
        self.assertIsNone(ref())

    def test_work_runs_inline_when_no_thread_can_start(self):
        # E.g. at interpreter shutdown, where Python refuses to start threads.
        ran = []
        bg = Background(threads=2)
        with mock.patch.object(threading.Thread, "start", side_effect=RuntimeError("no threads")):
            bg.submit(lambda: ran.append(1))
        self.assertEqual(ran, [1])
        self.assertTrue(bg.join(0.1))
        done = threading.Event()
        bg.submit(done.set)  # and it recovers once threads can start again
        self.assertTrue(done.wait(1))

    def test_idle_threads_exit_and_come_back_on_demand(self):
        background_module.IDLE_EXIT_S = 0.05
        bg = Background(threads=2)

        def workers():
            return [t for t in threading.enumerate() if t.name.startswith("agentcore-session-pool")]

        before = len(workers())
        bg.submit(lambda: None)
        self.assertTrue(bg.join(1))
        deadline = time.monotonic() + 2
        while len(workers()) > before and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertEqual(len(workers()), before)
        done = threading.Event()
        bg.submit(done.set)
        self.assertTrue(done.wait(1))


class WaiterCap(unittest.TestCase):
    def test_zero_waiters_means_fail_fast(self):
        pool, _, _ = make(capacity=1, pool={"max_waiters": 0})
        pool.acquire()
        t0 = time.monotonic()
        with self.assertRaises(PoolExhausted):
            pool.acquire(timeout=1)
        self.assertLess(time.monotonic() - t0, 0.1)
        self.assertEqual(pool.stats.rejected, 1)

    def test_only_current_waiters_count(self):
        pool, _, _ = make(capacity=1, pool={"max_waiters": 1})
        held = pool.acquire()
        got = []
        waiter = threading.Thread(target=lambda: got.append(pool.acquire(timeout=2)))
        waiter.start()
        deadline = time.monotonic() + 1
        while pool.waiting < 1 and time.monotonic() < deadline:
            time.sleep(0.005)
        with self.assertRaises(PoolExhausted):
            pool.acquire(timeout=1)  # a second waiter is one too many
        pool.release(held)
        waiter.join(2)
        self.assertEqual([lease.session_id for lease in got], [held.session_id])
        self.assertEqual(pool.waiting, 0)

    def test_overflow_applies_to_rejected_waiters(self):
        pool, _, _ = make(capacity=1, pool={"max_waiters": 0, "on_exhausted": "overflow"})
        pool.acquire()
        self.assertFalse(pool.acquire(timeout=1).managed)


class NewSessionRateLimit(unittest.TestCase):
    def test_default_stays_under_the_account_limit(self):
        # AgentCore allows 25 new sessions a second. Whatever its exact algorithm, the
        # pool never starts more than rate + burst - 1 = 24 in any one second.
        p = from_dict({}).pool
        self.assertEqual((p.max_new_sessions_per_s, p.new_session_burst), (20, 5))
        clock = Clock(0)
        limiter = RateLimiter(p.max_new_sessions_per_s, clock, p.new_session_burst)
        grants = []
        for _ in range(4000):  # 4 s in 1 ms steps, taking every grant on offer
            while limiter.try_take():
                grants.append(clock.t)
            clock.advance(0.001)
        worst = max(sum(1 for g in grants if t <= g < t + 1) for t in grants)
        self.assertLessEqual(worst, 24)

    def test_limits_new_sessions_not_reuse(self):
        pool, clock, _ = make(capacity=10, pool=limited(2, burst=2))
        a, _ = pool.try_acquire(), pool.try_acquire()
        self.assertIsNone(pool.try_acquire())  # burst of 2 used up
        self.assertEqual((pool.stats.rate_limited, pool.stats.saturated), (1, 0))
        pool.release(a)
        self.assertTrue(pool.try_acquire().reused)  # a returned session needs no token
        clock.advance(0.5)
        self.assertFalse(pool.try_acquire().reused)  # one token back after 1/rate s

    def test_rate_limited_borrow_takes_a_returned_session(self):
        pool, _, _ = make(capacity=10, pool=limited(1))
        held = pool.acquire()
        threading.Timer(0.05, pool.release, args=(held,)).start()
        got = pool.acquire(timeout=1)
        self.assertEqual(got.session_id, held.session_id)

    def test_rate_limited_borrow_waits_for_its_turn(self):
        pool, _, _ = make(capacity=50, clock=REAL_TIME, pool=limited(20, burst=5))
        for _ in range(5):
            pool.acquire()
        t0 = time.monotonic()
        self.assertFalse(pool.acquire(timeout=1).reused)
        self.assertLess(time.monotonic() - t0, 0.5)

    def test_waiters_take_turns_instead_of_all_polling(self):
        # 20 callers wait for new sessions at 10/s. Each books its own turn, so the
        # store is not asked by every waiter for every new grant.
        store = CountingStore()
        pool, _, _ = make(capacity=100, clock=REAL_TIME, store=store, pool=limited(10, burst=3))
        for _ in range(3):
            pool.acquire()
        store.acquires = 0
        got, lock = [], threading.Lock()

        def borrow():
            try:
                pool.acquire(timeout=1.5)
            except PoolExhausted:
                return
            with lock:
                got.append(time.monotonic())

        threads = [threading.Thread(target=borrow) for _ in range(20)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        got.sort()
        self.assertGreaterEqual(len(got), 10)
        self.assertTrue(all(b - a > 0.05 for a, b in itertools.pairwise(got)))
        # Waking all waiters for every grant, as a shared token makes them, is ~260 calls.
        self.assertLess(store.acquires, 150)

    def test_overflow_and_store_fallback_are_not_limited(self):
        # The pool must never become a single point of failure: a store outage
        # degrades to "no pool", as before the rate limit existed.
        class Down(MemoryStore):
            def acquire(self, *a, **k):
                raise StoreUnavailable("redis is down")

        pool, _, _ = make(store=Down(), pool=limited(1))
        self.assertFalse(pool.try_acquire().managed)
        self.assertFalse(pool.try_acquire().managed)

        pool, _, _ = make(capacity=1, pool={**limited(1), "on_exhausted": "overflow"})
        pool.acquire()
        self.assertFalse(pool.acquire(timeout=0.05).managed)

    def test_prewarm_respects_the_limit(self):
        pool, _, _ = make(capacity=10, keep_warm={"min_free": 5}, pool=limited(2, burst=2))
        Keeper(pool).tick()
        self.assertEqual(pool.stats.prewarmed, 2)

    def test_the_limit_survives_a_wall_clock_step(self):
        # Leases need wall time; the limiter must not: an NTP step back would
        # otherwise stop every new session for as long as the step.
        wall = Clock()
        with mock.patch("time.time", wall):
            pool, _, _ = make(clock=REAL_TIME, pool=limited(1000))
            self.assertIsNotNone(pool.try_acquire())
            wall.advance(-3600)
            time.sleep(0.01)
            self.assertIsNotNone(pool.try_acquire())

    def test_the_line_keeps_moving_when_using_a_booking_fails(self):
        class Broken(MemoryStore):
            fail = False

            def register(self, *a, **k):
                if self.fail:
                    raise ValueError("a bug in a custom store")
                return super().register(*a, **k)

        store = Broken()
        pool, _, _ = make(capacity=10, clock=REAL_TIME, store=store, pool=limited(10))
        pool.acquire()  # the only grant available right now
        store.fail = True
        with self.assertRaises(ValueError):
            pool.acquire(timeout=1)  # books the next grant, then using it blows up
        store.fail = False
        t0 = time.monotonic()
        pool.acquire(timeout=1)  # the next grant is 0.1 s away
        self.assertLess(time.monotonic() - t0, 0.4)  # not its 0.5-1 s safety recheck

    def test_the_booking_outlives_the_waiter_that_made_it(self):
        # A waiter about to time out books the next grant; one with more time gets it,
        # at its due time rather than at its own 0.5-1 s safety recheck.
        pool, _, _ = make(capacity=10, clock=REAL_TIME, pool=limited(4))
        pool.acquire()  # the next grant is 0.25 s away
        got, t0 = [], time.monotonic()

        def short():
            with contextlib.suppress(PoolExhausted):
                pool.acquire(timeout=0.1)

        def patient():
            pool.acquire(timeout=2)
            got.append(time.monotonic() - t0)

        threads = [threading.Thread(target=f) for f in (short, patient)]
        for t in threads:
            t.start()
            time.sleep(0.02)
        for t in threads:
            t.join(3)
        self.assertEqual(len(got), 1)
        self.assertLess(got[0], 0.45)

    def test_a_booking_nobody_waits_for_is_handed_back(self):
        pool, _, _ = make(capacity=10, clock=REAL_TIME, pool=limited(2))
        pool.acquire()  # the next grant is 0.5 s away
        with self.assertRaises(PoolExhausted):
            pool.acquire(timeout=0.05)  # books it, then gives up
        self.assertIsNone(pool._booking)
        time.sleep(0.5)
        self.assertIsNotNone(pool.try_acquire())  # the grant was not lost with the waiter

    def test_a_new_booking_gets_a_waiter_to_time_it(self):
        # The waiter timing booking 1 must not count as timing booking 2. Force the
        # order: another waiter takes booking 1 just before the timing waiter wakes.
        pool, _, _ = make(capacity=50, clock=REAL_TIME, pool=limited(4))
        pool.acquire()  # the next grant is 0.25 s away
        pool._waiting = 3  # two parked waiters and this thread
        pool._book()
        taken = threading.Event()

        def park():
            if pool._park(time.monotonic() + 3) is not None:
                taken.set()

        threads = [threading.Thread(target=park) for _ in range(2)]
        for t in threads:
            t.start()
            time.sleep(0.02)
        with pool._cond:  # hold the lock across the due time, then take the booking
            time.sleep(max(0.0, pool._booking_due - time.monotonic()) + 0.01)
            pool._booking = None
        time.sleep(0.02)  # the timing waiter wakes, finds no booking and sleeps on
        pool._book()  # booking 2, again 0.25 s away
        on_time = taken.wait(1.5)  # not at the waiters' 3 s limit
        pool.notify(everyone=True)
        for t in threads:
            t.join(5)
        self.assertTrue(on_time)

    def test_can_be_turned_off(self):
        pool, _, _ = make(capacity=500, pool=NO_LIMIT)
        self.assertTrue(all(pool.try_acquire() for _ in range(500)))

    def test_bad_values_are_rejected(self):
        for bad in (
            {"pool": {"max_new_sessions_per_s": 0}},
            {"pool": {"new_session_burst": 0}},
            {"pool": {"max_waiters": -1}},
            {"pool": {"housekeeping_interval_s": 0}},
        ):
            with self.subTest(bad=bad), self.assertRaises(ConfigError):
                from_dict(bad)


class SharedStore(MemoryStore):
    """Stands in for a store that other processes use too."""

    shared = True


class CountingSharedStore(SharedStore):
    def __init__(self):
        super().__init__()
        self.acquires = 0

    def acquire(self, *args):
        self.acquires += 1
        return super().acquire(*args)


class BusyStore(unittest.TestCase):
    """A store that answers it is too busy for now (all connections in use, throttled):
    the pool is loaded, the store is not down, so the pool's own rules still hold."""

    def busy_for(self, calls):
        class Busy(SharedStore):
            left = calls

            def acquire(self, *args):
                if self.left:
                    self.left -= 1
                    raise StoreBusy("no free connection")
                return super().acquire(*args)

        return Busy()

    def test_a_caller_waits_rather_than_being_given_a_cold_start(self):
        store = self.busy_for(0)
        pool, _, _ = make(capacity=1, store=store, clock=REAL_TIME)
        pool.release(pool.try_acquire())
        store.left = 3
        lease = pool.acquire(timeout=2)
        self.assertTrue(lease.managed and lease.reused)
        self.assertEqual(pool.stats.overflow, 0)
        # Counted apart: an alarm on store_errors means the store is down, not loaded.
        self.assertEqual((pool.stats.store_busy, pool.stats.store_errors), (3, 0))

    def test_still_busy_at_the_deadline_is_exhausted(self):
        pool, _, _ = make(store=self.busy_for(10**6), clock=REAL_TIME)
        with self.assertRaisesRegex(PoolExhausted, "busy"):
            pool.acquire(timeout=0.1)
        overflowing, _, _ = make(
            store=self.busy_for(10**6), clock=REAL_TIME, pool={"on_exhausted": "overflow"}
        )
        self.assertFalse(overflowing.acquire(timeout=0.1).managed)

    def test_with_no_waiting_allowed_it_is_exhausted_at_once(self):
        pool, _, _ = make(store=self.busy_for(10**6), pool={"max_waiters": 0})
        with self.assertRaises(PoolExhausted):
            pool.acquire()

    def test_a_busy_store_is_logged_as_busy_not_as_an_outage(self):
        pool, _, _ = make(store=self.busy_for(10**6), clock=REAL_TIME)
        with (
            self.assertLogs("agentcore_session_pool.pool", "WARNING") as logs,
            contextlib.suppress(PoolExhausted),
        ):
            pool.acquire(timeout=0.05)
        text = "\n".join(logs.output)
        self.assertIn("busy", text)
        self.assertNotIn("given new sessions", text)


class OnePollerPerProcess(unittest.TestCase):
    """Waiters in one process take turns asking a shared store: one asks, the others
    sleep until a release here or until it is their turn. A thousand waiting callers
    must not mean a thousand callers polling Redis."""

    def test_many_waiters_ask_the_store_about_as_often_as_one(self):
        store = CountingSharedStore()
        pool, _, _ = make(capacity=1, store=store, clock=REAL_TIME)
        held = pool.acquire()

        def wait():
            with contextlib.suppress(PoolExhausted):
                pool.acquire(timeout=1.0)

        waiters = [threading.Thread(target=wait) for _ in range(50)]
        for thread in waiters:
            thread.start()
        until(lambda: pool.waiting == 50)
        store.acquires = 0
        time.sleep(0.5)
        polls = store.acquires
        for thread in waiters:
            thread.join(5)
        pool.release(held)
        # One poller backing off from 25 ms asks some 10 times in half a second; fifty
        # waiters each polling asked hundreds of times.
        self.assertLess(polls, 30)

    def test_a_session_returned_by_another_process_is_found_soon(self):
        store = SharedStore()
        here, _, _ = make(capacity=1, store=store, clock=REAL_TIME)
        there, _, _ = make(capacity=1, store=store, clock=REAL_TIME)
        held = there.acquire()
        got = []
        waiters = [
            threading.Thread(target=lambda: got.append(here.acquire(timeout=5))) for _ in range(20)
        ]
        for thread in waiters:
            thread.start()
        until(lambda: here.waiting == 20)
        time.sleep(0.6)  # the poller has backed off as far as it goes
        returned = time.monotonic()
        there.release(held)  # nothing in this process hears of it
        self.assertTrue(until(lambda: got, timeout=2))
        self.assertLess(time.monotonic() - returned, 0.3)
        while len(got) < 20:  # pass it on, so every waiter ends
            n = len(got)
            here.release(got[-1])
            self.assertTrue(until(lambda n=n: len(got) > n, timeout=2))
        for thread in waiters:
            thread.join(5)

    def test_when_the_poller_gives_up_another_waiter_takes_over(self):
        store = SharedStore()
        here, _, _ = make(capacity=1, store=store, clock=REAL_TIME)
        there, _, _ = make(capacity=1, store=store, clock=REAL_TIME)
        held = there.acquire()
        got = []

        def short():
            with contextlib.suppress(PoolExhausted):
                here.acquire(timeout=0.1)

        impatient = threading.Thread(target=short)
        impatient.start()  # first in: the poller
        until(lambda: here.waiting == 1)
        patient = threading.Thread(target=lambda: got.append(here.acquire(timeout=5)))
        patient.start()
        impatient.join(5)
        time.sleep(0.2)
        returned = time.monotonic()
        there.release(held)
        self.assertTrue(until(lambda: got, timeout=2))
        self.assertLess(time.monotonic() - returned, 0.3)  # not the 1 s safety net
        patient.join(5)

    def test_many_sessions_returned_at_once_elsewhere_are_all_found_soon(self):
        # Whoever finds one tells the next waiter to look at once: there may be more.
        store = SharedStore()
        here, _, _ = make(capacity=20, store=store, clock=REAL_TIME)
        there, _, _ = make(capacity=20, store=store, clock=REAL_TIME)
        held = [there.acquire() for _ in range(20)]
        got = []

        def wait():
            with contextlib.suppress(PoolExhausted):
                got.append(here.acquire(timeout=3))

        waiters = [threading.Thread(target=wait) for _ in range(50)]
        for thread in waiters:
            thread.start()
        until(lambda: here.waiting == 50)
        time.sleep(0.3)
        returned = time.monotonic()
        for lease in held:
            there.release(lease)
        self.assertTrue(until(lambda: len(got) == 20, timeout=3))
        self.assertLess(time.monotonic() - returned, 0.3)
        for i in range(50):  # pass them on, so every waiter ends
            here.release(got[i])
            self.assertTrue(until(lambda i=i: len(got) >= min(50, 21 + i), timeout=2))
        for thread in waiters:
            thread.join(5)

    def test_waiters_fall_back_soon_once_the_store_is_found_down(self):
        # One caller learns the store is down: the others must not sleep on for a second.
        class GoesDown(SharedStore):
            down = False

            def acquire(self, *args):
                if self.down:
                    raise StoreUnavailable("redis is down")
                return super().acquire(*args)

        store = GoesDown()
        pool, _, _ = make(capacity=1, store=store, clock=REAL_TIME)
        pool.acquire()
        got = []
        waiters = [
            threading.Thread(target=lambda: got.append(pool.acquire(timeout=5))) for _ in range(20)
        ]
        for thread in waiters:
            thread.start()
        until(lambda: pool.waiting == 20)
        time.sleep(0.3)
        down = time.monotonic()
        store.down = True
        self.assertTrue(until(lambda: len(got) == 20, timeout=5))
        self.assertLess(time.monotonic() - down, 0.2)
        self.assertFalse(any(lease.managed for lease in got))
        for thread in waiters:
            thread.join(5)


class StoreTroubleIsLoggedForWhatItIs(unittest.TestCase):
    def test_an_outage_right_after_busy_calls_is_reported_as_an_outage(self):
        class Trouble(SharedStore):
            error = StoreBusy("no free connection")

            def acquire(self, *args):
                raise self.error

        store = Trouble()
        pool, _, _ = make(store=store, pool={"max_waiters": 0})
        with self.assertLogs("agentcore_session_pool.pool", "WARNING") as logs:
            with contextlib.suppress(PoolExhausted):
                pool.acquire()
            store.error = StoreUnavailable("redis is down")
            pool.acquire()
        text = "\n".join(logs.output)
        self.assertIn("too busy", text)
        self.assertIn("redis is down", text)
        self.assertIn("given new sessions", text)
        self.assertIn("max_connections", text)  # what to change for a busy store


class NewSessionRateAcrossPools(unittest.TestCase):
    """Pools on one shared store stand for processes: together they keep one rate."""

    def pools(self, store, capacity=10, **over):
        clock = Clock()
        first, _, _ = make(capacity=capacity, store=store, clock=clock, **over)
        second, _, _ = make(capacity=capacity, store=store, clock=clock, **over)
        return first, second, clock

    def test_pools_on_a_shared_store_share_the_rate(self):
        first, second, clock = self.pools(SharedStore(), pool=limited(10, burst=2))
        self.assertIsNotNone(first.try_acquire())
        self.assertIsNotNone(second.try_acquire())
        self.assertIsNone(first.try_acquire())  # the burst of 2 is used up, by both
        self.assertIsNone(second.try_acquire())
        self.assertEqual((first.stats.rate_limited, second.stats.rate_limited), (1, 1))
        clock.advance(0.1)
        self.assertIsNotNone(second.try_acquire())
        self.assertIsNone(first.try_acquire())

    def test_pools_on_a_store_of_their_own_keep_a_rate_each(self):
        first, second, _ = self.pools(MemoryStore(), pool=limited(10, burst=1))
        self.assertIsNotNone(first.try_acquire())
        self.assertIsNotNone(second.try_acquire())  # nothing says they are related

    def test_a_grant_not_needed_goes_back_to_the_shared_schedule(self):
        store = SharedStore()
        first, second, clock = self.pools(store, capacity=1, pool=limited(10, burst=2))
        self.assertIsNotNone(first.try_acquire())  # the one slot there is
        self.assertIsNone(second.try_acquire())  # had a grant, found no slot for it
        self.assertEqual(second.stats.saturated, 1)
        self.assertIsNotNone(store.take_grant(clock.t, 0.1, 0.1))  # the burst's second

    def test_an_outage_of_the_shared_schedule_degrades_to_a_fresh_session(self):
        class NoGrants(SharedStore):
            def take_grant(self, now, interval_s, tolerance_s):
                raise StoreUnavailable("redis is down")

        pool, _, _ = make(store=NoGrants(), pool=limited(10))
        lease = pool.acquire()
        self.assertFalse(lease.managed)
        self.assertEqual(pool.stats.store_errors, 1)

    def test_a_grant_that_cannot_be_returned_does_not_lose_the_session(self):
        class NoReturns(SharedStore):
            def return_grant(self, grant):
                raise StoreUnavailable("redis is down")

        pool, _, _ = make(capacity=1, store=NoReturns(), pool=limited(10))
        pool.release(pool.try_acquire())
        booked = pool._limiter.reserve()  # as a waiter whose booking came due
        lease = pool._attempt(count=False, grant=booked)
        self.assertTrue(lease.managed and lease.reused)
        self.assertEqual(pool.stats.store_errors, 1)

    def test_a_waiter_that_gives_up_is_not_failed_by_its_unreturnable_booking(self):
        class NoReturns(SharedStore):
            def return_grant(self, grant):
                raise StoreUnavailable("redis is down")

        pool, _, _ = make(store=NoReturns(), clock=REAL_TIME, pool=limited(1))
        pool.acquire()
        with self.assertRaises(PoolExhausted):  # and nothing else
            pool.acquire(timeout=0.05)
        self.assertEqual((pool.stats.store_errors, pool._booking), (1, None))

    def test_a_booking_that_fails_is_made_again(self):
        class FlakyBooking(SharedStore):
            failures = 1

            def book_grant(self, now, interval_s, tolerance_s):
                if self.failures:
                    self.failures -= 1
                    raise StoreUnavailable("redis blinked")
                return super().book_grant(now, interval_s, tolerance_s)

        pool, _, _ = make(capacity=5, store=FlakyBooking(), clock=REAL_TIME, pool=limited(10))
        pool.acquire()
        lease = pool.acquire(timeout=2)
        self.assertTrue(lease.managed and not lease.reused)
        self.assertEqual(pool.stats.store_errors, 1)

    def test_waiters_make_one_booking_between_them(self):
        entered, gate, calls = threading.Event(), threading.Event(), []

        class SlowBooking(SharedStore):
            def book_grant(self, now, interval_s, tolerance_s):
                calls.append("book")
                entered.set()
                gate.wait(5)
                return super().book_grant(now, interval_s, tolerance_s)

            def return_grant(self, grant):
                calls.append("return")
                super().return_grant(grant)

        # A slot every 10 s: however slow the machine, the booking never comes due.
        pool, _, _ = make(capacity=5, store=SlowBooking(), clock=REAL_TIME, pool=limited(0.1))
        pool.acquire()

        def give_up():
            with contextlib.suppress(PoolExhausted):
                pool.acquire(timeout=0.3)

        waiters = [threading.Thread(target=give_up) for _ in range(3)]
        waiters[0].start()
        self.assertTrue(entered.wait(5))  # the first is asking the store
        for w in waiters[1:]:
            w.start()
        self.assertTrue(until(lambda: pool.waiting == 3))  # the others wait with it
        time.sleep(0.05)  # ... and would have booked by now, if they were going to
        in_flight = list(calls)
        gate.set()
        for w in waiters:
            w.join(5)
        self.assertEqual(in_flight, ["book"])
        self.assertEqual(calls, ["book", "return"])  # the last to leave hands it back
        self.assertIsNone(pool._booking)

    def test_pools_together_stay_under_the_rate_with_every_grant_accounted_for(self):
        rate, burst, sessions = 50, 2, 20
        taken, returned, lock = [], [], threading.Lock()

        class Counting(SharedStore):
            def take_grant(self, *a):
                grant = super().take_grant(*a)
                if grant is not None:
                    taken.append(grant)
                return grant

            def book_grant(self, *a):
                grant = super().book_grant(*a)
                taken.append(grant)
                return grant

            def return_grant(self, grant):
                returned.append(grant)
                super().return_grant(grant)

        store, done = Counting(), []
        pools = [
            make(capacity=sessions, store=store, clock=REAL_TIME, pool=limited(rate, burst))[0]
            for _ in range(2)
        ]

        def borrow(i):
            lease = pools[i % 2].acquire(timeout=5)  # held: every borrower needs a new one
            with lock:
                done.append((time.monotonic(), lease))

        started = time.monotonic()
        threads = [threading.Thread(target=borrow, args=(i,)) for i in range(sessions)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(10)
        self.assertEqual(len(done), sessions)
        self.assertTrue(all(lease.managed and not lease.reused for _, lease in done))
        # Each pool by itself would have been allowed the rate: twice as fast together.
        last = max(at for at, _ in done)
        self.assertGreaterEqual(last - started, (sessions - burst) / rate - 0.005)
        self.assertEqual(len(taken) - len(returned), sessions)
        kept = [grant.slot for grant in taken if grant not in returned]
        self.assertEqual(len(set(kept)), sessions)  # no slot started two sessions

    def test_booking_ahead_does_not_hold_up_releases(self):
        entered, gate = threading.Event(), threading.Event()

        class SlowBooking(SharedStore):
            def book_grant(self, now, interval_s, tolerance_s):
                entered.set()
                gate.wait(5)  # a store round trip that takes its time
                return super().book_grant(now, interval_s, tolerance_s)

        pool, _, _ = make(capacity=5, store=SlowBooking(), clock=REAL_TIME, pool=limited(1))
        held, got = pool.acquire(), []
        waiter = threading.Thread(target=lambda: got.append(pool.acquire(timeout=5)))
        waiter.start()
        self.assertTrue(entered.wait(2))  # the waiter is booking its turn
        releasing = threading.Thread(target=pool.release, args=(held,))
        releasing.start()
        releasing.join(1)
        stuck = releasing.is_alive()
        gate.set()
        waiter.join(5)
        releasing.join(5)
        self.assertFalse(stuck)
        self.assertEqual([(g.session_id, g.reused) for g in got], [(held.session_id, True)])
        self.assertIsNone(pool._booking)  # not needed after all: handed back


class LastWaiterLeaving(unittest.TestCase):
    def test_its_booking_is_back_before_the_next_caller_books(self):
        # Returned any later, the slot lapses and the next caller waits an interval more.
        pool, _, _ = make(capacity=5, clock=REAL_TIME, pool=limited(0.1))
        held = pool.acquire()  # the next new session is 10 s away
        booked, returning, go, asked = [], threading.Event(), threading.Event(), threading.Event()
        limiter = pool._limiter
        reserve, give_back, try_take = limiter.reserve, limiter.give_back, limiter.try_take

        def slow_give_back(grant):
            if not returning.is_set():
                returning.set()
                go.wait(10)
            give_back(grant)

        def recording_reserve():
            booked.append(reserve())
            return booked[-1]

        def noting_try_take():
            if returning.is_set():
                asked.set()  # the arriving caller has found the rate limit in its way
            return try_take()

        limiter.give_back, limiter.reserve = slow_give_back, recording_reserve
        limiter.try_take = noting_try_take

        def give_up():
            with contextlib.suppress(PoolExhausted):
                pool.acquire(timeout=0.2)

        leaving = threading.Thread(target=give_up)
        leaving.start()
        self.assertTrue(returning.wait(10))  # it is handing its booking back
        arriving = threading.Thread(target=lambda: pool.release(pool.acquire(timeout=30)))
        arriving.start()
        self.assertTrue(asked.wait(10))
        time.sleep(0.05)  # room to book too early, if nothing stops it
        go.set()
        self.assertTrue(until(lambda: len(booked) == 2))
        pool.release(held)  # lets the arriving caller finish without the 10 s wait
        leaving.join(10)
        arriving.join(10)
        self.assertEqual(booked[1].slot, booked[0].slot)


class RateLimiterTurns(unittest.TestCase):
    def test_burst_then_one_turn_per_interval(self):
        limiter = RateLimiter(rate=10, clock=Clock(0), burst=2)
        self.assertEqual([limiter.try_take() is not None for _ in range(3)], [True, True, False])

    def test_bookings_are_spaced(self):
        limiter = RateLimiter(rate=10, clock=Clock(0))
        self.assertEqual(limiter.reserve().wait, 0)
        self.assertAlmostEqual(limiter.reserve().wait, 0.1)
        last = limiter.reserve()
        self.assertAlmostEqual(last.wait, 0.2)
        self.assertIsNone(limiter.try_take())  # nothing is usable right now
        limiter.give_back(last)  # nothing booked after it: its slot is free again
        self.assertAlmostEqual(limiter.reserve().wait, 0.2)

    def test_the_whole_burst_is_available_at_once(self):
        # 19 * 0.05 is not exactly 0.95 in floating point; the last grant must not slip.
        for rate, burst in [(20, 20), (20, 25), (10, 3), (7, 7), (1000, 50)]:
            with self.subTest(rate=rate, burst=burst):
                limiter = RateLimiter(rate, Clock(0), burst)
                taken = sum(1 for _ in range(burst + 5) if limiter.try_take())
                self.assertEqual(taken, burst)

    def test_a_grant_with_later_bookings_is_not_handed_out_twice(self):
        limiter = RateLimiter(rate=1, clock=Clock(0))
        first = limiter.try_take()
        self.assertAlmostEqual(limiter.reserve().wait, 1)  # someone books the next slot
        limiter.give_back(first)  # returning it would let two callers share second 1
        self.assertAlmostEqual(limiter.reserve().wait, 2)

    def test_a_grant_is_given_back_only_once(self):
        limiter = RateLimiter(rate=1, clock=Clock(0))
        grant = limiter.try_take()
        limiter.give_back(grant)
        self.assertIsNotNone(limiter.try_take())  # someone else has its slot now
        limiter.give_back(grant)
        self.assertIsNone(limiter.try_take())

    def test_unused_capacity_does_not_pile_up(self):
        clock = Clock(0)
        limiter = RateLimiter(rate=10, clock=clock, burst=2)
        clock.advance(60)  # a quiet minute still allows only the burst
        self.assertEqual([limiter.try_take() is not None for _ in range(3)], [True, True, False])


class MemoryStoreStack(unittest.TestCase):
    @staticmethod
    def _borrow_time(sessions, rounds=3000):
        store = MemoryStore()
        for i in range(sessions):
            store.release(store.register(f"s{i:040d}", "x", i, 60, sessions), i)
        t0 = time.perf_counter()
        for _ in range(rounds):
            store.release(store.acquire("x", sessions, 60, -1e9, -1e9), sessions)
        return time.perf_counter() - t0

    def test_borrow_cost_does_not_grow_with_pool_size(self):
        small, large = self._borrow_time(10), self._borrow_time(5000)
        # A scan per borrow makes the large pool ~500x slower; a stack keeps it ~1x.
        self.assertLess(large, small * 5)

    def test_skips_a_too_old_session_and_drains_it(self):
        store = MemoryStore()
        old, young = (
            store.register("o" * 33, "x", 0, 60, 5),
            store.register("y" * 33, "x", 50, 60, 5),
        )
        store.release(young, 60)
        store.release(old, 70)  # most recently used, but past its lifetime cutoff
        got = store.acquire("x", 80, 60, idle_cutoff=-1e9, age_cutoff=10)
        self.assertEqual(got.session_id, young.session_id)
        self.assertEqual(store.pop_draining(101, -1e9, 10), old.session_id)
        self.assertIsNone(store.pop_draining(101, -1e9, 10))

    def test_drains_the_least_recently_used_idle_session(self):
        store = MemoryStore()
        a, b = store.register("a" * 33, "x", 0, 60, 5), store.register("b" * 33, "x", 0, 60, 5)
        store.release(a, 1)
        store.release(b, 2)
        self.assertEqual(store.pop_draining(4, idle_cutoff=1.5, age_cutoff=-1e9), a.session_id)
        self.assertIsNone(store.pop_draining(4, idle_cutoff=1.5, age_cutoff=-1e9))
        self.assertEqual(store.acquire("x", 3, 60, 1.5, -1e9).session_id, b.session_id)

    def test_nothing_is_lent_when_the_newest_is_too_idle(self):
        store = MemoryStore()
        store.release(store.register("a" * 33, "x", 0, 60, 5), 1)
        self.assertIsNone(store.acquire("x", 3, 60, idle_cutoff=2, age_cutoff=-1e9))
        self.assertEqual(store.snapshot(2, -1e9).draining, 1)

    def test_leased_or_reaped_sessions_leave_the_stack(self):
        store = MemoryStore()
        a, b = store.register("a" * 33, "x", 0, 60, 5), store.register("b" * 33, "x", 0, 60, 5)
        store.release(a, 1)
        store.release(b, 2)
        (due,) = store.lease_due("k", 3, 60, -1e9, -1e9, due_cutoff=1.5, keep=2)
        self.assertEqual(due.session_id, a.session_id)
        self.assertEqual(store.reap(3, 0.5).idle_gone, [b.session_id])  # gone from mid-stack
        self.assertIsNone(store.acquire("x", 4, 60, -1e9, -1e9))
        store.release(due, 5)
        self.assertEqual(store.acquire("x", 6, 60, -1e9, -1e9).session_id, a.session_id)
        self.assertIsNone(store.acquire("x", 7, 60, -1e9, -1e9))


@unittest.skipUnless(hasattr(os, "fork"), "needs os.fork")
class ForkedChild(unittest.TestCase):
    def test_child_starts_with_an_empty_pool_of_its_own(self):
        # With a prefork server, sessions pooled before the fork belong to the parent:
        # two processes must never lend the same one.
        gate = threading.Event()

        class Stuck(FakeRuntime):
            def stop(self, session_id):
                gate.wait(5)

        pool, _, _ = make(capacity=3, runtime=Stuck(), background_threads=1)
        held, spare, broken = (pool.try_acquire() for _ in range(3))
        pool.release(spare)
        pool.release(broken, healthy=False)  # its stop is stuck in the parent
        pid = os.fork()
        if pid == 0:
            ok = False
            try:
                empty = pool.state().total == 0
                empty = empty and pool.stats.created == 0  # it counts from zero too
                leases = [pool.try_acquire() for _ in range(3)]
                fresh = all(x and not x.reused and x.session_id != held.session_id for x in leases)
                ok = empty and fresh
            finally:
                os._exit(0 if ok else 1)
        _, status = os.waitpid(pid, 0)
        gate.set()
        self.assertEqual(os.waitstatus_to_exitcode(status), 0)
        self.assertTrue(pool.join(5))
        self.assertEqual(pool.state().total, 2)  # the parent keeps its own
