"""Unit tests for the pool, store and keeper. Run: pytest"""

from __future__ import annotations

import os
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

from agentcore_session_pool import (
    ConfigError,
    Keeper,
    MemoryStore,
    PoolExhausted,
    SessionPool,
    StoreUnavailable,
    from_dict,
    load_config,
)
from agentcore_session_pool.agent import _WarmGuard

IDLE, LIFE = 900.0, 28800.0


class Clock:
    def __init__(self, t=1_000_000.0):
        self.t = t

    def __call__(self):
        return self.t

    def advance(self, dt):
        self.t += dt


class FakeRuntime:
    def __init__(self, idle=IDLE, life=LIFE):
        self.idle, self.life = idle, life
        self.stopped, self.pinged = [], []
        self.ping_cold = False

    def get_lifecycle(self):
        return self.idle, self.life

    def ping(self, session_id):
        self.pinged.append(session_id)
        return self.ping_cold

    def stop(self, session_id):
        self.stopped.append(session_id)


def make(capacity=3, clock=None, runtime=None, store=None, **over):
    d = {"pool": {"capacity": capacity, "acquire_timeout_s": 0.2, "lease_ttl_s": 120}}
    for section, values in over.items():
        d.setdefault(section, {}).update(values)
    clock = clock or Clock()
    runtime = runtime or FakeRuntime()
    return SessionPool(from_dict(d), runtime, store=store, clock=clock), clock, runtime


class BorrowReturn(unittest.TestCase):
    def test_first_borrow_creates_then_reuses(self):
        pool, clock, _ = make()
        a = pool.try_acquire()
        self.assertFalse(a.reused)
        pool.release(a)
        clock.advance(1)
        b = pool.try_acquire()
        self.assertTrue(b.reused)
        self.assertEqual(a.session_id, b.session_id)
        self.assertEqual((pool.stats.created, pool.stats.reused), (1, 1))

    def test_lent_session_is_not_lent_twice(self):
        pool, _, _ = make()
        a, b = pool.try_acquire(), pool.try_acquire()
        self.assertNotEqual(a.session_id, b.session_id)

    def test_lifo_prefers_most_recently_returned(self):
        pool, clock, _ = make()
        a, b = pool.try_acquire(), pool.try_acquire()
        pool.release(a)
        clock.advance(10)
        pool.release(b)
        clock.advance(1)
        self.assertEqual(pool.try_acquire().session_id, b.session_id)

    def test_capacity_is_a_hard_limit(self):
        pool, _, _ = make(capacity=2)
        seen = []
        pool.on_saturated(seen.append)
        pool.try_acquire(), pool.try_acquire()
        self.assertIsNone(pool.try_acquire())
        self.assertEqual(pool.stats.saturated, 1)
        self.assertEqual(seen[0].leased, 2)

    def test_concurrent_borrowers_get_distinct_sessions(self):
        pool, clock, _ = make(capacity=10)
        leases = [pool.try_acquire() for _ in range(10)]
        for lease in leases:
            pool.release(lease)
        clock.advance(1)
        barrier = threading.Barrier(50)

        def grab():
            barrier.wait()
            return pool.try_acquire(count_saturation=False)

        with ThreadPoolExecutor(50) as ex:
            got = [lease for lease in ex.map(lambda _: grab(), range(50)) if lease]
        self.assertEqual(len(got), 10)
        self.assertEqual(len({lease.session_id for lease in got}), 10)
        self.assertTrue(all(lease.reused for lease in got))


class Blocking(unittest.TestCase):
    def test_waiter_wakes_on_release(self):
        pool, _, _ = make(capacity=1)
        held = pool.acquire()
        threading.Timer(0.05, pool.release, args=(held,)).start()
        t0 = time.monotonic()
        got = pool.acquire(timeout=1.0)
        self.assertLess(time.monotonic() - t0, 0.5)
        self.assertEqual(got.session_id, held.session_id)
        self.assertEqual(pool.stats.waits, 1)

    def test_timeout_raises(self):
        pool, _, _ = make(capacity=1)
        pool.acquire()
        with self.assertRaises(PoolExhausted):
            pool.acquire(timeout=0.05)
        self.assertEqual(pool.stats.exhausted, 1)

    def test_overflow_hands_out_untracked_session_and_stops_it(self):
        pool, _, rt = make(capacity=1, pool={"on_exhausted": "overflow"})
        pool.acquire()
        extra = pool.acquire(timeout=0.05)
        self.assertFalse(extra.managed)
        pool.release(extra)
        self.assertEqual(rt.stopped, [extra.session_id])
        self.assertEqual(pool.state().total, 1)

    def test_context_manager_returns_and_retires_on_error(self):
        pool, clock, rt = make()
        with pool.session() as s:
            sid = s.id
        self.assertEqual(pool.state().free, 1)
        clock.advance(1)
        with self.assertRaises(RuntimeError), pool.session() as s:
            self.assertEqual(s.id, sid)
            raise RuntimeError("agent call failed")
        self.assertEqual(pool.state().total, 0)
        self.assertEqual(rt.stopped, [sid])


class NeverLendACold(unittest.TestCase):
    """The reasons a borrowed session could turn out cold, and what stops each."""

    def test_session_near_idle_expiry_is_not_lent(self):
        pool, clock, _ = make()
        a = pool.try_acquire()
        pool.release(a)
        clock.advance(IDLE - 60 + 1)  # inside the safety margin
        b = pool.try_acquire()
        self.assertNotEqual(b.session_id, a.session_id)
        self.assertFalse(b.reused)

    def test_session_near_max_lifetime_is_not_lent(self):
        pool, clock, _ = make()
        a = pool.try_acquire()
        pool.release(a)
        for _ in range(int((LIFE - 600) // 300) + 1):  # keep it busy so it never idles out
            clock.advance(300)
            lease = pool.try_acquire()
            pool.release(lease)
            if lease.session_id != a.session_id:
                break
        self.assertNotEqual(lease.session_id, a.session_id)
        self.assertGreater(clock.t - 1_000_000.0, LIFE - 600 - 300)

    def test_auto_reads_timeouts_from_runtime(self):
        pool, _, _ = make(runtime=FakeRuntime(idle=300, life=3600))
        self.assertEqual((pool.idle_timeout_s, pool.max_lifetime_s), (300, 3600))

    def test_false_warm_is_counted_and_age_restarts(self):
        pool, clock, _ = make()
        a = pool.try_acquire()
        pool.release(a, cold=True)  # brand new: cold is expected, not a defect
        self.assertEqual(pool.stats.false_warm, 0)
        clock.advance(5)
        b = pool.try_acquire()
        pool.release(b, cold=False)
        clock.advance(5)
        c = pool.try_acquire()
        pool.release(c, cold=True)  # reused yet cold: false warm
        self.assertEqual((pool.stats.warm_hits, pool.stats.false_warm), (1, 1))
        self.assertAlmostEqual(pool.stats.false_warm_rate, 0.5)
        self.assertEqual(pool.store._records[c.session_id].created_at, clock.t)

    def test_flush_after_deploy(self):
        pool, _, rt = make()
        a, b = pool.try_acquire(), pool.try_acquire()
        pool.release(a)
        self.assertEqual(pool.flush(), 1)  # the free one goes now
        self.assertIn(a.session_id, rt.stopped)
        pool.release(b)  # the lent one goes when it comes back
        self.assertIn(b.session_id, rt.stopped)
        self.assertEqual(pool.state().total, 0)

    def test_unhealthy_release_retires(self):
        pool, _, rt = make()
        a = pool.try_acquire()
        pool.release(a, healthy=False)
        self.assertEqual(rt.stopped, [a.session_id])
        self.assertEqual(pool.state().total, 0)


class Leases(unittest.TestCase):
    def test_expired_lease_is_stopped_not_relent(self):
        pool, clock, rt = make()
        a = pool.try_acquire()
        clock.advance(121)
        Keeper(pool).tick()
        self.assertEqual(rt.stopped, [a.session_id])
        self.assertEqual(pool.stats.lease_expired, 1)
        self.assertEqual(pool.state().total, 0)

    def test_stale_holder_cannot_release_or_renew(self):
        pool, clock, _ = make()
        a = pool.try_acquire()
        clock.advance(121)
        Keeper(pool).tick()
        pool.release(a)
        self.assertFalse(pool.renew(a))
        self.assertEqual(pool.stats.stale_releases, 2)
        self.assertEqual(pool.state().total, 0)

    def test_fencing_token_protects_a_relent_session(self):
        store = MemoryStore()
        old = store.register("s" * 33, "x", 0, 10, 5)
        store.release(old, 1)
        new = store.acquire("y", 2, 10, -1e9, -1e9)
        self.assertEqual(store.release(old, 3), "stale")  # old holder shows up late
        self.assertEqual(store.release(new, 4), "freed")

    def test_renew_keeps_a_long_request_alive(self):
        pool, clock, rt = make()
        a = pool.try_acquire()
        clock.advance(100)
        self.assertTrue(pool.renew(a))
        clock.advance(100)
        Keeper(pool).tick()
        self.assertEqual(rt.stopped, [])
        pool.release(a)
        self.assertEqual(pool.state().free, 1)


class CapacityAccounting(unittest.TestCase):
    def test_draining_sessions_still_hold_a_slot_until_reclaimed(self):
        pool, clock, _ = make(capacity=1)
        a = pool.try_acquire()
        pool.release(a)
        clock.advance(IDLE - 30)  # not lendable, but alive at the runtime
        st = pool.state()
        self.assertEqual((st.free, st.draining), (0, 1))
        clock.advance(31)  # now the runtime has reclaimed it
        Keeper(pool).tick()
        self.assertEqual(pool.state().total, 0)
        self.assertEqual(pool.stats.idle_expired, 1)

    def test_full_of_draining_sessions_evicts_one_instead_of_blocking(self):
        pool, clock, rt = make(capacity=1)
        a = pool.try_acquire()
        pool.release(a)
        clock.advance(IDLE - 30)
        b = pool.try_acquire()
        self.assertIsNotNone(b)
        self.assertFalse(b.reused)
        self.assertEqual(rt.stopped, [a.session_id])

    def test_on_retire_stop_frees_slots_eagerly(self):
        pool, clock, rt = make(session={"on_retire": "stop"})
        a = pool.try_acquire()
        pool.release(a)
        clock.advance(IDLE - 30)
        Keeper(pool).tick()
        self.assertEqual(rt.stopped, [a.session_id])


class KeepWarm(unittest.TestCase):
    def test_default_never_pings_or_prewarms(self):
        pool, clock, rt = make()
        pool.release(pool.try_acquire())
        clock.advance(800)
        Keeper(pool).tick()
        self.assertEqual((rt.pinged, pool.stats.prewarmed), ([], 0))

    def test_min_free_prewarms_and_keeps_alive(self):
        pool, clock, rt = make(capacity=5, keep_warm={"min_free": 2})
        keeper = Keeper(pool)
        keeper.tick()
        self.assertEqual(pool.stats.prewarmed, 2)
        self.assertEqual(pool.state().free, 2)
        rt.pinged.clear()
        for _ in range(400):  # ~33 min in 5 s ticks
            clock.advance(5)
            keeper.tick()
        self.assertEqual(pool.state().free, 2)
        self.assertEqual(pool.stats.prewarmed, 2)  # same two sessions, kept alive
        self.assertGreaterEqual(pool.stats.keepalive_pings, 4)
        self.assertTrue(pool.try_acquire().reused)

    def test_only_min_free_are_kept_the_rest_idle_out(self):
        pool, clock, _ = make(capacity=10, keep_warm={"min_free": 1})
        leases = [pool.try_acquire() for _ in range(6)]
        for lease in leases:
            pool.release(lease)
        keeper = Keeper(pool)
        for _ in range(200):
            clock.advance(5)
            keeper.tick()
        self.assertEqual(pool.state().total, 1)
        self.assertEqual(pool.stats.idle_expired, 5)

    def test_schedule_window(self):
        from datetime import datetime
        from zoneinfo import ZoneInfo

        tz = ZoneInfo("Asia/Taipei")
        clock = Clock(datetime(2026, 11, 20, 11, 50, tzinfo=tz).timestamp())  # a Friday
        pool, _, _ = make(
            capacity=10,
            clock=clock,
            keep_warm={
                "timezone": "Asia/Taipei",
                "schedule": [
                    {
                        "start": "11:55",
                        "duration_s": 3600,
                        "min_free": 4,
                        "days": ["mon", "tue", "wed", "thu", "fri"],
                    }
                ],
            },
        )
        keeper = Keeper(pool)
        keeper.tick()
        self.assertEqual(pool.state().free, 0)  # 11:50, before the window
        clock.advance(600)
        keeper.tick()
        self.assertEqual(pool.state().free, 4)  # 12:00, inside
        clock.advance(24 * 3600)  # Saturday noon: not a listed day
        self.assertEqual(pool.config.keep_warm.effective_min_free(clock.t), 0)


class Resilience(unittest.TestCase):
    def test_store_outage_degrades_to_fresh_sessions(self):
        class Down(MemoryStore):
            def acquire(self, *a, **k):
                raise StoreUnavailable("redis is down")

        pool, _, rt = make(store=Down())
        lease = pool.acquire()
        self.assertFalse(lease.managed)
        self.assertEqual(pool.stats.store_errors, 1)
        pool.release(lease)
        self.assertEqual(rt.stopped, [lease.session_id])

    def test_stop_failure_does_not_break_release(self):
        class Flaky(FakeRuntime):
            def stop(self, session_id):
                raise OSError("network")

        pool, _, _ = make(runtime=Flaky())
        pool.release(pool.try_acquire(), healthy=False)
        self.assertEqual(pool.stats.stop_errors, 1)

    def test_keeper_survives_a_failing_tick(self):
        # One bad tick (store outage, runtime error) must not end housekeeping:
        # without the keeper, expired leases are never taken back.
        class FlakyReap(MemoryStore):
            def __init__(self):
                super().__init__()
                self.reaps = 0

            def reap(self, now, idle_timeout_s):
                self.reaps += 1
                if self.reaps == 1:
                    raise StoreUnavailable("redis is down")
                return super().reap(now, idle_timeout_s)

        store = FlakyReap()
        pool, _, _ = make(store=store)
        stop = threading.Event()
        worker = threading.Thread(target=Keeper(pool).run, args=(stop, 0.01), daemon=True)
        worker.start()
        deadline = time.monotonic() + 2
        while store.reaps < 3 and time.monotonic() < deadline:
            time.sleep(0.01)
        alive = worker.is_alive()
        stop.set()
        worker.join(1)
        self.assertTrue(alive)
        self.assertGreaterEqual(store.reaps, 3)
        self.assertEqual(pool.stats.keeper_errors, 1)

    def test_custom_store_is_used_even_when_falsy(self):
        class Sized(MemoryStore):
            def __len__(self):
                return len(self._records)  # 0 while empty, so bool(store) is False

        store = Sized()
        pool, _, _ = make(store=store)
        self.assertIs(pool.store, store)


class ConfigFile(unittest.TestCase):
    def test_example_file_loads(self):
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        cfg = load_config(os.path.join(root, "config.example.yaml"))
        self.assertEqual(cfg.pool.capacity, 100)
        self.assertIsNone(cfg.session.idle_timeout_s)  # "auto"
        self.assertEqual(cfg.keep_warm.schedule[0].min_free, 20)

    def test_rejects_bad_values(self):
        for bad in (
            {"pool": {"capacity": 0}},
            {"pool": {"on_exhausted": "panic"}},
            {"pool": {"capacityy": 3}},
            {"pool": {"capacity": 2}, "keep_warm": {"min_free": 3}},
            {"keep_warm": {"timezone": "Asia/Taipai"}},
            {"keep_warm": {"schedule": [{"start": "25:00", "duration_s": 60, "min_free": 1}]}},
            {"keep_warm": {"schedule": [{"start": "noon", "duration_s": 60, "min_free": 1}]}},
            {"keep_warm": {"schedule": [{"start": "11:55", "duration_s": 0, "min_free": 1}]}},
        ):
            with self.subTest(bad=bad), self.assertRaises(ConfigError):
                from_dict(bad)

    def test_margin_must_fit_inside_runtime_timeout(self):
        with self.assertRaises(ConfigError):
            make(runtime=FakeRuntime(idle=60))  # default 60 s margin leaves nothing

    def test_yaml_round_trip(self):
        with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as f:
            f.write(
                "pool:\n  capacity: 7\nsession:\n  idle_timeout_s: 300\n  max_lifetime_s: auto\n"
            )
        try:
            cfg = load_config(f.name)
        finally:
            os.unlink(f.name)
        self.assertEqual((cfg.pool.capacity, cfg.session.idle_timeout_s), (7, 300.0))


class AgentSide(unittest.TestCase):
    def test_warm_guard_reports_cold_exactly_once(self):
        g = _WarmGuard()
        self.assertEqual([g.first_call() for _ in range(3)], [True, False, False])


if __name__ == "__main__":
    unittest.main()
