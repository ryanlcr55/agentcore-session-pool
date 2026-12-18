"""Unit tests for the pool, store and keeper. Run: pytest"""

from __future__ import annotations

import dataclasses
import io
import json
import os
import sys
import tempfile
import threading
import time
import types
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

from agentcore_session_pool import (
    BotoRuntime,
    ConfigError,
    Keeper,
    MemoryStore,
    PoolExhausted,
    SessionPoolError,
    StoreUnavailable,
    from_dict,
    load_config,
)
from agentcore_session_pool.agent import _WarmGuard
from support import IDLE, LIFE, FakeRuntime, make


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
            return pool.try_acquire()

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
        self.assertEqual(pool.stats.leases_expired, 1)
        self.assertEqual(pool.state().total, 0)

    def test_stale_holder_cannot_release_or_renew(self):
        pool, clock, _ = make()
        a = pool.try_acquire()
        clock.advance(121)
        Keeper(pool).tick()
        pool.release(a)
        self.assertFalse(pool.renew(a))
        self.assertEqual(pool.stats.stale_leases, 2)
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


class BotoClients(unittest.TestCase):
    """How BotoRuntime builds its clients, against a stand-in for the boto3 module."""

    ARN = "arn:aws:bedrock-agentcore:ap-northeast-1:123456789012:runtime/rt-1"

    def build(self, arn=ARN, make=BotoRuntime, **kwargs):
        made = []

        def client(name, **options):
            made.append((name, options))
            return object()

        with mock.patch.dict(sys.modules, {"boto3": types.SimpleNamespace(client=client)}):
            runtime = make(arn, **kwargs)
        return made, runtime

    def test_clients_use_boto3s_own_settings_unless_told_otherwise(self):
        options = {"region_name": "ap-northeast-1", "config": None}
        self.assertEqual(
            self.build()[0],
            [("bedrock-agentcore", options), ("bedrock-agentcore-control", options)],
        )

    def test_connection_settings_reach_both_clients(self):
        settings = object()  # a botocore Config: timeouts, retries, connection pool
        made, _ = self.build(qualifier="prod", config=settings)
        self.assertEqual([options["config"] for _, options in made], [settings, settings])

    def test_the_region_is_the_arns_unless_given(self):
        made, _ = self.build(region="us-west-2")
        self.assertEqual({options["region_name"] for _, options in made}, {"us-west-2"})
        with self.assertRaises(ValueError):
            self.build("rt-1")  # not an ARN: nothing to take the region from

    def test_clients_come_from_the_session_given(self):
        made = []

        class Session:
            def client(self, name, **options):
                made.append((name, options))
                return object()

        BotoRuntime(self.ARN, session=Session())
        self.assertEqual(
            [name for name, _ in made], ["bedrock-agentcore", "bedrock-agentcore-control"]
        )

    def test_from_config_takes_the_runtime_section(self):
        cfg = from_dict({"runtime": {"arn": self.ARN, "qualifier": "prod"}})
        settings = object()
        made, runtime = self.build(cfg.runtime, make=BotoRuntime.from_config, config=settings)
        self.assertEqual((runtime.arn, runtime.qualifier), (self.ARN, "prod"))
        self.assertEqual(
            {(options["region_name"], options["config"]) for _, options in made},
            {("ap-northeast-1", settings)},
        )
        cfg = from_dict({"runtime": {"arn": self.ARN, "region": "eu-west-1"}})
        made, _ = self.build(cfg.runtime, make=BotoRuntime.from_config)
        self.assertEqual({options["region_name"] for _, options in made}, {"eu-west-1"})
        with self.assertRaises(ConfigError):
            BotoRuntime.from_config(from_dict({}).runtime)  # no runtime.arn


class BotoLifecycle(unittest.TestCase):
    """BotoRuntime.get_lifecycle on real boto3 clients, answered by botocore's Stubber."""

    def setUp(self):
        try:
            import boto3
            from botocore.stub import Stubber
        except ImportError:
            self.skipTest("boto3 is not installed")
        session = boto3.session.Session(
            aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1"
        )
        self.runtime = BotoRuntime(BotoClients.ARN, session=session)
        self.stub = Stubber(self.runtime._control)
        self.enterContext(self.stub)

    def answer(self, lifecycle):
        return {
            "agentRuntimeArn": BotoClients.ARN,
            "agentRuntimeName": "rt",
            "agentRuntimeId": "rt-1",
            "agentRuntimeVersion": "1",
            "createdAt": "2026-12-15T00:00:00Z",
            "lastUpdatedAt": "2026-12-15T00:00:00Z",
            "roleArn": "arn:aws:iam::123456789012:role/rt",
            "status": "READY",
            "lifecycleConfiguration": lifecycle,
        }

    def test_reads_the_runtimes_timeouts(self):
        lifecycle = {"idleRuntimeSessionTimeout": 300, "maxLifetime": 3600}
        self.stub.add_response(
            "get_agent_runtime", self.answer(lifecycle), {"agentRuntimeId": "rt-1"}
        )
        self.assertEqual(self.runtime.get_lifecycle(), (300.0, 3600.0))
        self.assertEqual(self.runtime._control.meta.region_name, "ap-northeast-1")  # the ARN's

    def test_timeouts_left_out_are_the_service_defaults(self):
        self.stub.add_response("get_agent_runtime", self.answer({}), {"agentRuntimeId": "rt-1"})
        self.assertEqual(self.runtime.get_lifecycle(), (900.0, 28800.0))


class BotoStop(unittest.TestCase):
    """BotoRuntime.stop against a stand-in client: boto3 itself is not needed."""

    class NotFound(Exception):
        pass

    def runtime(self, error):
        calls, not_found = [], self.NotFound

        class Client:
            class exceptions:
                ResourceNotFoundException = not_found

            def stop_runtime_session(self, **kwargs):
                calls.append(kwargs)
                if error is not None:
                    raise error

        rt = BotoRuntime.__new__(BotoRuntime)  # skip __init__: it builds real clients
        rt.arn, rt.qualifier, rt._data = "arn", "DEFAULT", Client()
        return rt, calls

    def test_stop_names_the_session(self):
        rt, calls = self.runtime(None)
        rt.stop("s" * 33)
        expected = {"agentRuntimeArn": "arn", "qualifier": "DEFAULT", "runtimeSessionId": "s" * 33}
        self.assertEqual(calls, [expected])

    # Both answers below are the 404 ResourceNotFoundException a real runtime gave
    # (ap-northeast-1, 2026-12-15); only the wording tells them apart.
    def test_a_session_already_gone_counts_as_stopped(self):
        sid = "s" * 33
        rt, _ = self.runtime(self.NotFound(f"Session {sid} not found or has been terminated"))
        rt.stop(sid)  # the pool must not keep trying to stop it

    def test_a_runtime_or_endpoint_that_does_not_exist_is_not_a_stopped_session(self):
        # A mistyped qualifier would otherwise make every stop look done while the
        # sessions live on at the runtime.
        missing = "No endpoint or agent found with qualifier 'DEFAULT' for agent 'arn'"
        rt, _ = self.runtime(self.NotFound(missing))
        with self.assertRaises(self.NotFound):
            rt.stop("s" * 33)

    def test_any_other_failure_is_raised_so_the_pool_tries_again(self):
        rt, _ = self.runtime(OSError("network"))
        with self.assertRaises(OSError):
            rt.stop("s" * 33)


class BotoPing(unittest.TestCase):
    """BotoRuntime.ping against a stand-in client. A ping that raises makes the keeper
    retire the session, so a reply it cannot read must not raise."""

    def ping(self, raw):
        calls = []

        class Client:
            def invoke_agent_runtime(self, **kwargs):
                calls.append(kwargs)
                return {"response": io.BytesIO(raw)}

        rt = BotoRuntime.__new__(BotoRuntime)  # skip __init__: it builds real clients
        rt.arn, rt.qualifier, rt._data = "arn", "DEFAULT", Client()
        return rt.ping("s" * 33), calls

    def test_ping_asks_for_json_and_names_the_session(self):
        _, calls = self.ping(b"{}")
        self.assertEqual(
            calls,
            [
                {
                    "agentRuntimeArn": "arn",
                    "qualifier": "DEFAULT",
                    "runtimeSessionId": "s" * 33,
                    "contentType": "application/json",
                    "accept": "application/json",
                    "payload": b'{"action": "ping"}',
                }
            ],
        )

    def test_reply_says_whether_it_was_a_cold_start(self):
        replies = {
            "plain JSON, cold": (b'{"cold_start": true}', True),
            "plain JSON, warm": (b'{"cold_start": false, "vm_id": "ab"}', False),
            "event stream: the last event counts": (
                b'data: {"progress": 1}\n\ndata: {"cold_start": true}\n\n',
                True,
            ),
            "JSON encoded twice": (json.dumps(json.dumps({"cold_start": True})).encode(), True),
        }
        for shape, (raw, cold) in replies.items():
            with self.subTest(shape):
                self.assertIs(self.ping(raw)[0], cold)

    def test_a_reply_it_cannot_read_counts_as_warm(self):
        # The call got through, so the session is alive and its idle timer restarted.
        nested = b"[" * 100_000 + b"]" * 100_000  # too deep for the JSON parser
        for raw in [b"", b"pong", b"[1, 2]", b"data: not json\n\n", b'{"ok": true}', nested]:
            with self.subTest(raw=raw[:20]):
                self.assertIs(self.ping(raw)[0], False)
        self.assertIs(self.ping(b"\xff\xfe")[0], False)

    def test_only_a_true_flag_counts_as_a_cold_start(self):
        # Taking "false" or 0 for a cold start would restart the session's age, and it
        # could then be lent past its real maximum lifetime.
        for flag in ['"false"', '"true"', "1", "0", "null", "{}"]:
            with self.subTest(flag=flag):
                self.assertIs(self.ping(b'{"cold_start": ' + flag.encode() + b"}")[0], False)


class Flaky(MemoryStore):
    """A store that can be switched off: every call then fails, as during an outage."""

    down = False

    def __getattribute__(self, name):
        attribute = super().__getattribute__(name)
        if name.startswith("_") or name == "down" or not callable(attribute) or not self.down:
            return attribute

        def unreachable(*args, **kwargs):
            raise StoreUnavailable("redis: timed out")

        return unreachable


class ReturnsOwed(unittest.TestCase):
    """A session returned while the store was unreachable is returned again once it
    answers. Otherwise an outage of a second would leave every session returned during
    it lent to nobody until its lease ran out, and then stopped."""

    def lost_return(self, **release):
        store = Flaky()
        pool, clock, runtime = make(store=store)
        lease = pool.acquire()
        clock.advance(1)
        store.down = True
        pool.release(lease, **release)  # the store never hears of it
        store.down = False
        self.assertEqual(pool.state().leased, 1)
        return pool, clock, runtime, store, lease

    def test_it_is_returned_when_the_store_is_back(self):
        pool, clock, runtime, _, lease = self.lost_return()
        clock.advance(10)
        pool.housekeep()
        self.assertEqual((pool.state().free, pool.state().leased), (1, 0))
        again = pool.acquire()
        self.assertEqual((again.session_id, again.reused), (lease.session_id, True))
        self.assertEqual(runtime.stopped, [])

    def test_the_first_borrow_after_the_outage_brings_it_back(self):
        # Not only the next housekeeping pass, which may be seconds away.
        pool, _, _, _, lease = self.lost_return()
        first = pool.acquire()  # finds the store answering again
        self.assertNotEqual(first.session_id, lease.session_id)
        second = pool.acquire()
        self.assertEqual((second.session_id, second.reused), (lease.session_id, True))

    def test_it_idles_from_when_it_was_really_returned(self):
        pool, clock, *_ = self.lost_return()
        clock.advance(IDLE - 60 - 1)  # one second before it is too idle to lend
        pool.housekeep()
        self.assertEqual(pool.state().free, 1)
        clock.advance(1)
        self.assertEqual((pool.state().free, pool.state().draining), (0, 1))

    def test_one_returned_as_unhealthy_is_still_stopped(self):
        pool, clock, runtime, _, lease = self.lost_return(healthy=False)
        clock.advance(10)
        pool.housekeep()
        self.assertEqual(runtime.stopped, [lease.session_id])
        self.assertEqual(pool.state().total, 0)

    def test_while_the_store_is_still_down_it_waits(self):
        pool, clock, runtime, store, _ = self.lost_return()
        store.down = True
        for _ in range(3):
            clock.advance(10)
            with self.assertRaises(StoreUnavailable):
                pool.housekeep()
        store.down = False
        pool.housekeep()
        self.assertEqual((pool.state().free, pool.state().leased), (1, 0))
        self.assertEqual(runtime.stopped, [])

    def test_one_already_taken_back_is_let_go(self):
        pool, clock, _, store, _ = self.lost_return()
        clock.advance(200)
        store.reap(clock(), IDLE)  # another process found the lease run out
        pool.housekeep()
        self.assertEqual(pool.stats.stale_leases, 1)
        pool.housekeep()
        self.assertEqual(pool.stats.stale_leases, 1)  # asked once, not at every pass

    def test_a_forked_child_does_not_make_its_parents_returns(self):
        pool, clock, *_ = self.lost_return()
        pool._reset_after_fork()
        clock.advance(10)
        pool.housekeep()
        self.assertEqual(pool.state().leased, 1)  # still the parent's to return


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

    def test_a_store_that_fails_is_reported_now_and_then_not_per_request(self):
        # Nothing else tells an operator that every request is a cold start again.
        class Down(MemoryStore):
            def acquire(self, *a, **k):
                raise StoreUnavailable("redis: connection refused")

        pool, clock, _ = make(store=Down())
        with self.assertLogs("agentcore_session_pool", "WARNING") as logs:
            for _ in range(3):
                pool.acquire()
        self.assertEqual(len(logs.records), 1)
        self.assertIn("connection refused", logs.output[0])
        clock.advance(31)
        with self.assertLogs("agentcore_session_pool", "WARNING") as logs:
            pool.acquire()
        self.assertEqual(len(logs.records), 1)
        self.assertIn("3 call", logs.output[0])  # the two it kept quiet about, and this one
        self.assertEqual(pool.stats.store_errors, 4)

    def test_housekeeping_on_a_store_that_is_down_does_not_fill_the_log(self):
        class Down(MemoryStore):
            def reap(self, *a, **k):
                raise StoreUnavailable("redis: connection refused")

        pool, clock, _ = make(store=Down(), pool={"housekeeping_interval_s": 5})
        with self.assertLogs("agentcore_session_pool", "WARNING") as logs:
            for _ in range(4):
                clock.advance(6)  # housekeeping is due each time
                pool.release(pool.acquire())
        self.assertEqual(len(logs.records), 1)  # and that one without a traceback
        self.assertIsNone(logs.records[0].exc_info)
        self.assertEqual(pool.stats.housekeeping_errors, 4)

    def test_store_outage_does_not_fail_a_caller_who_found_the_pool_full(self):
        class NoSnapshot(MemoryStore):
            def state(self, idle_cutoff, age_cutoff):
                raise StoreUnavailable("redis is down")

        pool, _, _ = make(capacity=1, store=NoSnapshot())
        alerts = []
        pool.on_saturated(alerts.append)
        pool.try_acquire()
        self.assertIsNone(pool.try_acquire())  # full, and the alert cannot be built
        self.assertEqual((pool.stats.saturated, pool.stats.store_errors, alerts), (1, 1, []))

    def test_a_keep_warm_session_that_cannot_be_registered_returns_its_grant(self):
        class NoRegister(MemoryStore):
            def register(self, *a, **k):
                raise StoreUnavailable("redis is down")

        pool, clock, _ = make(
            store=NoRegister(), pool={"max_new_sessions_per_s": 1, "new_session_burst": 1}
        )
        with self.assertRaises(StoreUnavailable):  # the keeper logs it and carries on
            pool._new_session(clock())
        self.assertIsNotNone(pool._limiter.try_take())

    def test_store_outage_does_not_fail_a_release_that_reports_cold(self):
        class Flaky(MemoryStore):
            down = False

            def mark_recreated(self, session_id, now):
                if self.down:
                    raise StoreUnavailable("redis is down")
                super().mark_recreated(session_id, now)

            def release(self, lease, now, retire=False):
                if self.down:
                    raise StoreUnavailable("redis is down")
                return super().release(lease, now, retire)

        store = Flaky()
        pool, _, _ = make(store=store)
        pool.release(pool.try_acquire())
        again = pool.try_acquire()
        store.down = True
        pool.release(again, cold=True)  # must not raise into the caller's request
        self.assertEqual((pool.stats.false_warm, pool.stats.store_errors), (1, 2))

    def test_store_outage_does_not_tell_a_holder_its_lease_is_lost(self):
        class Down(MemoryStore):
            def renew(self, lease, now, lease_ttl_s):
                raise StoreUnavailable("redis is down")

        pool, _, _ = make(store=Down())
        lease = pool.try_acquire()
        self.assertTrue(pool.renew(lease))  # not known to be lost: keep going
        self.assertEqual((pool.stats.store_errors, pool.stats.stale_leases), (1, 0))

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
        self.assertEqual(pool.stats.housekeeping_errors, 1)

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
        self.assertEqual((cfg.keep_warm.min_free, cfg.keep_warm.lead_s), (0, 60))

    def test_rejects_bad_values(self):
        for bad in (
            {"pool": {"capacity": 0}},
            {"pool": {"on_exhausted": "panic"}},
            {"pool": {"capacityy": 3}},
            {"pool": {"capacity": 2}, "keep_warm": {"min_free": 3}},
            {"keep_warm": {"min_free": -1}},
            # Wrong types: a quoted number, a bool, a list where a mapping belongs.
            {"pool": {"capacity": "100"}},
            {"pool": {"acquire_timeout_s": True}},
            {"pool": {"capacity": 2.5}},
            {"session": {"safety_margin_s": "60"}},
            {"runtime": {"region": 1}},
            {"keep_warm": {"min_free": "4"}},
            {"pool": [1, 2]},
        ):
            with self.subTest(bad=bad), self.assertRaises(ConfigError):
                from_dict(bad)

    def test_a_choice_names_the_values_it_takes(self):
        for section, key, choices in (
            ("pool", "on_exhausted", "'error', 'overflow'"),
            ("session", "on_retire", "'expire', 'stop'"),
        ):
            with self.subTest(key=key), self.assertRaises(ConfigError) as caught:
                from_dict({section: {key: "panic"}})
            self.assertIn(f"{section}.{key} must be one of {choices}", str(caught.exception))

    def test_a_config_cannot_be_changed_once_made(self):
        cfg = from_dict({})
        with self.assertRaises(dataclasses.FrozenInstanceError):
            cfg.pool.capacity = 5  # type: ignore[misc]
        changed = dataclasses.replace(cfg, pool=dataclasses.replace(cfg.pool, capacity=5))
        self.assertEqual((cfg.pool.capacity, changed.validate().pool.capacity), (100, 5))

    def test_config_errors_are_value_errors_of_this_package(self):
        with self.assertRaises(ConfigError) as caught:
            from_dict({"pool": {"capacity": 0}})
        self.assertIsInstance(caught.exception, ValueError)
        self.assertIsInstance(caught.exception, SessionPoolError)

    def test_keep_warm_time_windows_are_gone(self):
        # When to keep sessions warm is up to whatever runs the Keeper (a cron, an
        # EventBridge schedule). An old file must say so, not silently keep them warm.
        for old in ({"schedule": []}, {"timezone": "Asia/Taipei"}):
            with self.subTest(old=old), self.assertRaises(ConfigError) as caught:
                from_dict({"keep_warm": old})
            self.assertIn("schedule", str(caught.exception))
            self.assertIn("Keeper", str(caught.exception))

    def test_numbers_may_be_written_as_ints(self):
        cfg = from_dict({"pool": {"acquire_timeout_s": 2, "max_new_sessions_per_s": 5}})
        self.assertEqual(cfg.pool.acquire_timeout_s, 2)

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
