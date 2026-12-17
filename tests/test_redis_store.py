"""RedisStore on a real Redis: the contract every SessionStore meets, and what only a
store shared between processes can get wrong.

    TEST_REDIS_URL=redis://127.0.0.1:6379/0 pytest tests/test_redis_store.py

Without TEST_REDIS_URL the tests that need a server are skipped. With it, a server that
cannot be reached fails them: CI must not pass by skipping. Each test keeps to keys under
a prefix of its own and deletes them afterwards; none sends a server-wide command.

TEST_REDIS_CLUSTER_URL, the address of any node of a Redis cluster, adds a run of the
contract through redis-py's cluster client.
"""

from __future__ import annotations

import itertools
import json
import math
import os
import random
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import uuid
from unittest import mock

from agentcore_session_pool import Lease, MemoryStore, PoolState, StoreBusy, StoreUnavailable
from store_contract import StoreContract
from support import REAL_TIME, Clock, make

try:
    import redis
    import redis.cluster
except ImportError:  # the base install: nothing here can run
    redis = None
else:
    import agentcore_session_pool.stores.redis as redis_store
    from agentcore_session_pool import RedisStore

URL = os.environ.get("TEST_REDIS_URL")
CLUSTER_URL = os.environ.get("TEST_REDIS_CLUSTER_URL")
WORKER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "redis_worker.py")
ANY = float("-inf")
TTL = 30.0
NOBODY_LISTENS = "redis://127.0.0.1:1/0"

needs_package = unittest.skipUnless(redis, "the redis package is not installed")
needs_server = unittest.skipUnless(redis and URL, "set TEST_REDIS_URL to test on a real Redis")
needs_cluster = unittest.skipUnless(
    redis and CLUSTER_URL, "set TEST_REDIS_CLUSTER_URL to test on a Redis cluster"
)


class OnRedis:
    """Stores on the test server, under keys nothing else uses."""

    def setUp(self):
        self.client = redis.Redis.from_url(URL)
        self.prefix = f"pool-test-{uuid.uuid4().hex[:12]}"
        self.stores = []
        self.addCleanup(self.forget)
        super().setUp()

    def new_store(self, name=None, **options):
        name = name or uuid.uuid4().hex[:8]
        store = RedisStore.from_url(URL, name, prefix=self.prefix, **options)
        self.stores.append(store)
        return store

    def keys(self):
        return sorted(key.decode() for key in self.client.scan_iter(match=f"{self.prefix}:*"))

    def forget(self):
        """Delete everything the test stored, as losing the data would."""
        for key in self.keys():
            self.client.delete(key)

    def tearDown(self):
        super().tearDown()
        for store in self.stores:
            store.close()
        self.client.close()


@needs_server
class RedisStoreContract(OnRedis, StoreContract, unittest.TestCase):
    """The same tests MemoryStore passes. They hand in every time themselves, so here the
    schedule of new sessions goes by the caller's clock; ServerClock covers Redis's own."""

    def new_store(self):
        return super().new_store(server_time=False)


@needs_cluster
class RedisClusterContract(StoreContract, unittest.TestCase):
    """The contract once more through redis-py's cluster client, which sends a script
    to the node that holds its keys and fails in ways of its own."""

    def setUp(self):
        self.client = redis.cluster.RedisCluster.from_url(
            CLUSTER_URL, socket_timeout=2, socket_connect_timeout=2
        )
        self.prefix = f"pool-test-{uuid.uuid4().hex[:12]}"
        self.addCleanup(self.forget)
        super().setUp()

    def new_store(self, **options):
        options = {"server_time": False, **options}
        return RedisStore(self.client, uuid.uuid4().hex[:8], prefix=self.prefix, **options)

    def forget(self):
        for key in self.client.scan_iter(match=f"{self.prefix}:*"):
            self.client.delete(key)
        self.client.close()

    def test_a_script_may_read_the_servers_clock(self):
        store = self.new_store(server_time=True)
        took = [store.take_grant(now, 60.0, 0.0) for now in (0.0, 10.0**12, 500.0)]
        self.assertEqual([g is not None for g in took], [True, False, False])

    def test_the_lead_is_timed_by_the_servers_clock(self):
        # A caller whose clock runs far ahead must not take a lead that has not run out.
        store = self.new_store(server_time=True)
        self.assertTrue(store.lead("k1", 0.0, 60.0))
        self.assertFalse(store.lead("k2", 10.0**12, 60.0))
        store.resign("k1")
        self.assertTrue(store.lead("k2", 0.0, 60.0))


@needs_server
class Connections(OnRedis, unittest.TestCase):
    def test_callers_beyond_the_connection_limit_wait_for_a_connection(self):
        # Every waiting caller is a thread calling Redis, async callers included: past the
        # limit they must queue for a connection, not fail and fall back to cold starts.
        store = self.new_store(max_connections=2)
        errors = []

        def call():
            try:
                for _ in range(20):
                    store.snapshot(ANY, ANY)
            except Exception as error:
                errors.append(error)

        threads = [threading.Thread(target=call) for _ in range(16)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(10)
        self.assertEqual(errors, [])

    def test_no_free_connection_fails_that_call_only(self):
        # This process is busy, Redis is not down: the next caller must not be turned away.
        store = self.new_store(max_connections=1, timeout_s=0.05)
        connections = store._client.connection_pool
        held = connections.get_connection()
        with self.assertRaises(StoreUnavailable):
            store.snapshot(ANY, ANY)
        connections.release(held)
        store.snapshot(ANY, ANY)  # at once, not after retry_after_s

    def test_a_return_does_not_queue_behind_borrows(self):
        # A return is what frees a session: with every connection taken by callers who
        # want one, it must still get through, or they all wait longer still.
        store = self.new_store(max_connections=2, timeout_s=0.05)
        lease = store.register("s-1", "me", 1000.0, 60.0, 10)
        connections = store._client.connection_pool
        held = [connections.get_connection(), connections.get_connection()]
        self.addCleanup(lambda: [connections.release(c) for c in held])
        with self.assertRaises(StoreBusy):
            store.snapshot(ANY, ANY)
        self.assertEqual(store.release(lease, 1001.0), "freed")
        store.stopped("s-2")  # also gives a place back

    def test_closing_the_store_closes_the_returns_connections_too(self):
        store = self.new_store()
        store.release(store.register("s-1", "me", 1000.0, 60.0, 10), 1001.0)
        returns = store._returns_client.connection_pool
        opened = [c for c in returns._connections if c is not None]
        self.assertTrue(opened)
        store.close()
        self.assertTrue(all(c._sock is None for c in opened))

    def test_a_store_given_its_own_client_returns_on_it(self):
        store = RedisStore(self.client, uuid.uuid4().hex[:8], prefix=self.prefix)
        lease = store.register("s-1", "me", 1000.0, 60.0, 10)
        self.assertEqual(store.release(lease, 1001.0), "freed")

    def test_redis_down_still_turns_callers_away_for_a_moment(self):
        store = RedisStore.from_url("redis://127.0.0.1:1/0", "nobody", timeout_s=0.05)
        self.addCleanup(store.close)
        with self.assertRaises(StoreUnavailable):
            store.snapshot(ANY, ANY)
        with self.assertRaisesRegex(StoreUnavailable, "a moment ago"):
            store.snapshot(ANY, ANY)


@needs_server
class SameAsMemoryStore(OnRedis, unittest.TestCase):
    """The same calls, made up at random, to a MemoryStore and a RedisStore: every answer
    and every count has to match. The contract tests cover what was thought of; this
    covers orders of events that were not."""

    CAPACITY, IDLE = 6, 900.0

    def test_random_calls_get_the_same_answers(self):
        for seed in range(12):
            with self.subTest(seed=seed):
                self.rng = random.Random(seed)
                self.pair = (MemoryStore(), self.new_store(server_time=False))
                self.now, self.made = 1000.0, 0
                self.held, self.grants = [], []  # (memory's, redis's) leases and grants
                for step in range(300):
                    self.step = f"seed {seed}, step {step}"
                    self.now += self.rng.choice([0.25, 1, 3, 3, 10, 10, 45, 200, 700])
                    self.rng.choice(self.calls)()
                    self.same(lambda s: s.snapshot(*self.cutoffs()))

    @property
    def calls(self):
        chances = {
            self.register: 6,
            self.borrow: 10,
            self.give_back: 12,
            self.renew: 2,
            self.stopped: 4,
            self.recreated: 1,
            self.drain: 2,
            self.keep_warm: 2,
            self.grant: 3,
            self.return_grant: 2,
            self.lead: 3,
            self.resign: 1,
            lambda: self.same(lambda s: s.stops_due(self.now, 30.0), sorted): 2,
            lambda: self.same(lambda s: s.flush(self.now), sorted): 1,
            lambda: self.same(lambda s: s.reap(self.now, self.IDLE), self.reaped_seen): 4,
        }
        return [call for call, chance in chances.items() for _ in range(chance)]

    def cutoffs(self):
        return self.now - (self.IDLE - 60), self.now - 1500  # as a pool works them out

    def same(self, call, seen=lambda answer: answer):
        """Make the call on both stores: their answers, which must look the same."""
        memory, ours = (call(store) for store in self.pair)
        self.assertEqual(seen(ours), seen(memory), self.step)
        return memory, ours

    def each_its_own(self, things, call, seen=lambda answer: answer):
        """The same for a call that takes each store's own lease or grant."""
        return self.same(lambda store: call(store, things[self.pair.index(store)]), seen)

    def some_session(self):
        return f"s{self.rng.randrange(self.made + 2)}"  # now and then one that never was

    def lease_seen(self, lease):
        return lease and (lease.session_id, lease.token, lease.expires_at, lease.reused)

    def leases_seen(self, leases):
        return sorted(self.lease_seen(lease) for lease in leases)

    def reaped_seen(self, reaped):
        lists = (reaped.expired_leases, reaped.idle_gone, reaped.stops_abandoned)
        return [sorted(sessions) for sessions in lists]

    def grant_seen(self, grant):
        return grant and (grant.wait, grant.slot)  # the two count their changes differently

    def hold(self, leases):
        if leases[0] is not None:
            self.held.append(leases)

    def lead(self):
        holder, ttl = self.rng.choice(["k1", "k2", "k3"]), self.rng.choice([5.0, 30.0, 300.0])
        self.same(lambda s: s.lead(holder, self.now, ttl))

    def resign(self):
        holder = self.rng.choice(["k1", "k2", "k3"])
        self.same(lambda s: s.resign(holder))

    def register(self):
        name, self.made = f"s{self.made}", self.made + 1
        new = lambda s: s.register(name, "a", self.now, TTL, self.CAPACITY)  # noqa: E731
        self.hold(self.same(new, self.lease_seen))

    def borrow(self):
        borrow = lambda s: s.acquire("b", self.now, TTL, *self.cutoffs())  # noqa: E731
        self.hold(self.same(borrow, self.lease_seen))

    def give_back(self):
        if self.held:
            leases = self.rng.choice(self.held)  # may be one given back before: then stale
            retire = self.rng.random() < 0.2
            self.each_its_own(leases, lambda s, lease: s.release(lease, self.now, retire=retire))
            if self.rng.random() < 0.8:
                self.held.remove(leases)

    def renew(self):
        if self.held:
            leases = self.rng.choice(self.held)
            self.each_its_own(leases, lambda s, lease: s.renew(lease, self.now, TTL))

    def stopped(self):
        session = self.some_session()
        self.same(lambda s: s.stopped(session))

    def recreated(self):
        if self.held:  # its holder reports it, as a pool does
            session = self.rng.choice(self.held)[0].session_id
            self.same(lambda s: s.mark_recreated(session, self.now))

    def drain(self):
        def every_one(store):
            found = []
            while (session := store.pop_draining(self.now, *self.cutoffs())) is not None:
                found.append(session)
            return found

        self.same(every_one, sorted)  # which goes first is each store's own business

    def keep_warm(self):
        due, keep = self.now - self.rng.choice([5, 50, 500]), self.rng.randrange(4)
        lease = lambda s: s.lease_due("k", self.now, TTL, *self.cutoffs(), due, keep)  # noqa: E731
        memory, ours = self.same(lease, self.leases_seen)
        ours = {lease.session_id: lease for lease in ours}
        self.held += [(lease, ours[lease.session_id]) for lease in memory]

    def grant(self):
        ask = self.rng.choice(["take_grant", "book_grant"])
        grants = self.same(lambda s: getattr(s, ask)(self.now, 2.0, 4.0), self.grant_seen)
        if grants[0] is not None:
            self.grants.append(grants)

    def return_grant(self):
        if self.grants:
            grants = self.rng.choice(self.grants)  # the latest, an earlier one, one sent before
            self.each_its_own(grants, lambda s, grant: s.return_grant(grant))


@needs_server
class Times(OnRedis, unittest.TestCase):
    """Times keep every digit on the way through Lua, whose own number-to-text keeps 14:
    at today's dates that is a tenth of a millisecond."""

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
        self.assertIsNone(store.acquire("b", self.T + 1, TTL, self.T, ANY))  # used at the cutoff
        just_before = math.nextafter(self.T, 0)
        self.assertEqual(store.snapshot(just_before, ANY).free, 1)
        self.assertIsNotNone(store.acquire("b", self.T + 1, TTL, just_before, ANY))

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


@needs_server
class ServerClock(OnRedis, unittest.TestCase):
    """Unless told otherwise the schedule of new sessions goes by Redis's clock: machines
    whose clocks differ would otherwise each let extra sessions through."""

    def test_callers_whose_clocks_disagree_share_one_schedule(self):
        store = self.new_store()
        clocks = [0.0, 10.0**12, 500.0, time.time() + 3600]
        took = [store.take_grant(now, 60.0, 0.0) for now in clocks]
        self.assertEqual([g is not None for g in took], [True, False, False, False])

    def test_a_burst_is_granted_at_once_then_the_rate_applies(self):
        store = self.new_store()
        took = [store.take_grant(0.0, 60.0, 4 * 60.0) for _ in range(8)]
        self.assertEqual(sum(g is not None for g in took), 5)

    def test_a_booking_waits_until_redis_says_it_is_time(self):
        store = self.new_store()
        first = store.book_grant(0.0, 60.0, 0.0)
        second = store.book_grant(0.0, 60.0, 0.0)
        seconds, micros = self.client.time()
        self.assertEqual(first.wait, 0)
        self.assertAlmostEqual(first.slot, seconds + micros / 1e6, delta=5)
        self.assertEqual(second.slot, first.slot + 60.0)
        self.assertTrue(55 < second.wait <= 60, second.wait)

    def test_a_returned_grant_can_be_taken_again(self):
        store = self.new_store()
        grant = store.take_grant(0.0, 60.0, 0.0)
        self.assertIsNone(store.take_grant(0.0, 60.0, 0.0))
        store.return_grant(grant)
        store.return_grant(grant)  # sent again: still one slot
        self.assertIsNotNone(store.take_grant(0.0, 60.0, 0.0))
        self.assertIsNone(store.take_grant(0.0, 60.0, 0.0))


@needs_server
class SentTwice(OnRedis, unittest.TestCase):
    """A client that got no reply sends its command again."""

    def test_a_registration_sent_twice_is_one_lease(self):
        store = self.new_store()
        first = store.register("s1", "a", 5.0, TTL, 4)
        again = store.register("s1", "a", 5.0, TTL, 4)  # not "the pool is full"
        self.assertEqual(again, first)
        self.assertEqual(store.snapshot(ANY, ANY).leased, 1)
        self.assertEqual(store.release(again, 6.0), "freed")

    def test_a_late_copy_does_not_get_someone_elses_lease(self):
        store = self.new_store()
        first = store.register("s1", "a", 5.0, TTL, 4)
        self.assertTrue(store.renew(first, 6.0, TTL))
        self.assertIsNone(store.register("s1", "a", 5.0, TTL, 4))  # the lease has moved on
        store.release(first, 7.0)
        self.assertIsNone(store.register("s1", "a", 5.0, TTL, 4))  # free: not a new session
        current = store.acquire("b", 8.0, TTL, ANY, ANY)
        self.assertIsNone(store.register("s1", "a", 5.0, TTL, 4))
        self.assertEqual(store.release(current, 9.0), "freed")


@needs_server
class OnePoolPerName(OnRedis, unittest.TestCase):
    def test_stores_on_the_same_name_are_one_pool(self):
        here, there = self.new_store("agent"), self.new_store("agent")
        here.release(here.register("s1", "a", 0, TTL, 4), 1)
        lease = there.acquire("b", 2, TTL, ANY, ANY)
        self.assertEqual(lease.session_id, "s1")
        self.assertIsNone(here.acquire("a", 3, TTL, ANY, ANY))
        self.assertEqual(here.snapshot(ANY, ANY).leased, 1)

    def test_pools_with_different_names_do_not_mix(self):
        one, other = self.new_store("one"), self.new_store("other")
        one.release(one.register("s1", "a", 0, TTL, 1), 1)
        self.assertIsNone(other.acquire("b", 2, TTL, ANY, ANY))
        self.assertEqual(other.snapshot(ANY, ANY).total, 0)
        self.assertIsNotNone(other.register("s2", "b", 2, TTL, 1))  # its own capacity
        self.assertIsNotNone(one.take_grant(0, 60.0, 0.0))
        self.assertIsNotNone(other.take_grant(0, 60.0, 0.0))  # and its own schedule

    def test_every_key_of_a_pool_has_the_same_hash_tag(self):
        # A cluster keeps keys with one {tag} on one node, which a script needs.
        store = self.new_store("agent")
        store.release(store.register("stopping", "a", 0, TTL, 9), 1, retire=True)
        store.register("lent", "a", 0, TTL, 9)
        store.flush(2)  # "lent" is to be retired when it comes back
        store.release(store.register("old", "a", 0, TTL, 9), 3)
        self.assertIsNone(store.acquire("b", 4, TTL, ANY, 0))  # finds "old" too old to lend
        store.release(store.register("free", "a", 5, TTL, 9), 6)
        store.take_grant(0, 60.0, 0.0)
        keys = self.keys()
        self.assertEqual(len(keys), 9)
        self.assertEqual({key.rsplit(":", 1)[0] for key in keys}, {f"{self.prefix}:{{agent}}"})

    def test_a_client_that_decodes_replies_works_too(self):
        client = redis.Redis.from_url(URL, decode_responses=True)
        self.addCleanup(client.close)
        store = RedisStore(client, "agent", prefix=self.prefix)
        lease = store.register("s1", "a", 0.5, TTL, 4)
        self.assertEqual((lease.session_id, lease.expires_at), ("s1", 0.5 + TTL))
        self.assertEqual(store.release(lease, 1), "freed")
        self.assertEqual(store.acquire("b", 2, TTL, ANY, ANY).session_id, "s1")
        self.assertEqual(store.reap(2 + TTL, 900).expired_leases, ["s1"])
        self.assertEqual(store.stops_due(999, 30), ["s1"])
        grant = store.book_grant(0, 60.0, 0.0)
        self.assertEqual((type(grant.wait), type(grant.slot), type(grant.seq)), (float, float, int))

    def test_grants_from_before_the_data_was_lost_are_not_honoured(self):
        store = self.new_store()
        old = store.take_grant(0, 60.0, 0.0)
        self.forget()
        new = store.take_grant(0, 60.0, 0.0)
        self.assertNotEqual(new.seq, old.seq)  # the count did not start over
        store.return_grant(old)
        self.assertIsNone(store.take_grant(0, 60.0, 0.0))  # the new grant's slot is still taken


class DeadClient:
    """Stands in for a client whose every call fails the same way, or with error set
    to None answers with an empty list."""

    def __init__(self, error):
        self.error, self.calls = error, 0

    def register_script(self, source):
        def run(keys, args):
            self.calls += 1
            self.fail()
            return []

        return run

    def fail(self):
        if self.error is not None:
            raise self.error


class SlowDeadClient(DeadClient):
    """One whose calls take their time to fail, as a timeout does: until `hold` is set."""

    def __init__(self, error):
        super().__init__(error)
        self.hold, self.trying = threading.Event(), threading.Event()
        self.hold.set()

    def fail(self):
        self.trying.set()
        self.hold.wait(10)
        super().fail()


@needs_package
class Outage(unittest.TestCase):
    """A pool must go on without its store, and quickly: every failure reaches it as
    StoreUnavailable, and a server just found unreachable is left alone for a moment
    instead of making each caller wait for its own timeout."""

    def test_every_call_fails_as_store_unavailable(self):
        store = RedisStore.from_url(NOBODY_LISTENS, timeout_s=0.2, retry_after_s=0)
        self.addCleanup(store.close)
        lease = Lease("s1", 1, "a", TTL, True)
        calls = [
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
            lambda: store.return_grant(store_grant()),
            lambda: store.snapshot(ANY, ANY),
        ]
        for call in calls:
            with self.assertRaises(StoreUnavailable):
                call()

    def test_after_a_failure_the_next_calls_fail_without_trying(self):
        client = DeadClient(redis.exceptions.ConnectionError("connection refused"))
        store = RedisStore(client, retry_after_s=60)
        for _ in range(3):
            with self.assertRaises(StoreUnavailable) as caught:
                store.snapshot(ANY, ANY)
            self.assertIn("connection refused", str(caught.exception))  # still says why
        self.assertEqual(client.calls, 1)

    def test_a_timeout_counts_as_unreachable_too(self):
        client = DeadClient(redis.exceptions.TimeoutError("timed out"))
        store = RedisStore(client, retry_after_s=60)
        for _ in range(2):
            with self.assertRaises(StoreUnavailable):
                store.snapshot(ANY, ANY)
        self.assertEqual(client.calls, 1)

    def clock(self):
        """Put the clock the store waits by in the test's hands: set .t to move it."""
        clock = Clock(0.0)
        patcher = mock.patch.object(redis_store, "_monotonic", clock)
        patcher.start()
        self.addCleanup(patcher.stop)
        return clock

    def test_it_tries_again_after_a_moment(self):
        clock = self.clock()
        client = DeadClient(redis.exceptions.ConnectionError("connection refused"))
        store = RedisStore(client, retry_after_s=5)
        for clock.t, tried in [(0, 1), (4.9, 1), (5, 2), (9.9, 2), (10, 3)]:
            with self.assertRaises(StoreUnavailable):
                store.snapshot(ANY, ANY)
            self.assertEqual(client.calls, tried, clock.t)

    def test_while_one_caller_finds_out_the_others_do_not_wait(self):
        # Without this, every caller arriving after the pause would sit out a timeout
        # of its own before the first of them had its answer.
        clock = self.clock()
        client = SlowDeadClient(redis.exceptions.TimeoutError("timed out"))
        store = RedisStore(client, retry_after_s=5)
        with self.assertRaises(StoreUnavailable):
            store.snapshot(ANY, ANY)
        clock.t = 6  # the pause is over: the next caller tries again
        client.hold.clear()
        probe = threading.Thread(target=self.assertRaises, args=(StoreUnavailable, store.flush, 0))
        probe.start()
        self.assertTrue(client.trying.wait(5))  # it is waiting for Redis now
        for _ in range(5):
            with self.assertRaises(StoreUnavailable):
                store.snapshot(ANY, ANY)  # would hang here if it went to Redis too
        client.hold.set()
        probe.join(5)
        self.assertEqual(client.calls, 2)  # the first failure, and the one caller who tried

    def test_once_redis_answers_everyone_goes_through_again(self):
        clock = self.clock()
        client = DeadClient(redis.exceptions.ConnectionError("connection refused"))
        store = RedisStore(client, retry_after_s=5)
        with self.assertRaises(StoreUnavailable):
            store.snapshot(ANY, ANY)
        client.error = None
        clock.t = 6
        self.assertEqual([store.flush(0) for _ in range(3)], [[]] * 3)
        self.assertEqual(client.calls, 4)

    def test_a_cluster_that_cannot_be_reached_fails_the_same_way(self):
        # redis-py raises this one outside its RedisError family.
        error = redis.exceptions.RedisClusterException("Redis Cluster cannot be connected")
        client = DeadClient(error)
        store = RedisStore(client, retry_after_s=60)
        for _ in range(2):
            with self.assertRaises(StoreUnavailable):
                store.snapshot(ANY, ANY)
        self.assertEqual(client.calls, 1)

    def test_an_error_reply_does_not_stop_the_next_call(self):
        # The server answered, so it is there: nothing to wait out.
        client = DeadClient(redis.exceptions.ResponseError("READONLY"))
        store = RedisStore(client, retry_after_s=60)
        for _ in range(2):
            with self.assertRaises(StoreUnavailable):
                store.snapshot(ANY, ANY)
        self.assertEqual(client.calls, 2)

    def test_a_name_that_would_break_the_hash_tag_is_refused(self):
        client = DeadClient(None)
        for bad in [{"name": "a{b"}, {"name": "a}b"}, {"prefix": "p{q}"}]:
            with self.assertRaises(ValueError):
                RedisStore(client, **bad)

    def test_the_cause_is_kept(self):
        error = redis.exceptions.ConnectionError("connection refused")
        with self.assertRaises(StoreUnavailable) as caught:
            RedisStore(DeadClient(error)).snapshot(ANY, ANY)
        self.assertIs(caught.exception.__cause__, error)
        self.assertIn("connection refused", str(caught.exception))

    def test_a_pool_whose_redis_is_gone_still_serves(self):
        store = RedisStore.from_url(NOBODY_LISTENS, timeout_s=0.2)
        self.addCleanup(store.close)
        pool, _, runtime = make(clock=REAL_TIME, store=store)
        started = time.monotonic()
        leases = [pool.acquire() for _ in range(20)]
        self.assertLess(time.monotonic() - started, 2)
        self.assertEqual({lease.managed for lease in leases}, {False})  # fresh sessions
        self.assertEqual(len({lease.session_id for lease in leases}), 20)
        for lease in leases:
            pool.release(lease)
        self.assertEqual(sorted(runtime.stopped), sorted(lease.session_id for lease in leases))
        self.assertGreater(pool.stats.store_errors, 0)


class Unplugged:
    """A real client whose every call fails, as on a broken connection, while down is set."""

    def __init__(self, client):
        self.client, self.down = client, False

    def register_script(self, source):
        script = self.client.register_script(source)

        def run(keys, args):
            if self.down:
                raise redis.exceptions.TimeoutError("timed out")
            return script(keys=keys, args=args)

        return run

    def close(self):
        self.client.close()


@needs_server
class AfterAnOutage(OnRedis, unittest.TestCase):
    def test_sessions_returned_while_redis_was_away_are_lent_again(self):
        # Review round 7: Redis stalled for a second, and the nine sessions returned in
        # that second sat unlendable for the whole lease and were then stopped.
        client = Unplugged(redis.Redis.from_url(URL))
        store = RedisStore(client, "p", prefix=self.prefix, retry_after_s=0.05)
        self.stores.append(store)
        pool, _, runtime = make(capacity=10, clock=REAL_TIME, store=store)
        leases = [pool.acquire() for _ in range(9)]
        client.down = True
        for lease in leases:
            pool.release(lease)
        self.assertEqual(pool.stats.store_errors, 9)
        client.down = False
        time.sleep(0.1)  # past the moment in which the store does not even try
        again = [pool.acquire() for _ in range(9)]
        # The first of them is what finds Redis answering, and starts the returns.
        self.assertEqual([x.reused for x in again], [False] + [True] * 8)
        self.assertLess({x.session_id for x in again[1:]}, {x.session_id for x in leases})
        self.assertEqual(runtime.stopped, [])
        for lease in again:
            pool.release(lease)
        self.assertEqual(pool.state(), PoolState(free=10, draining=0, leased=0, stopping=0))


def store_grant():
    from agentcore_session_pool.limits import Grant

    return Grant(0.0, 1.0, seq=1)


@needs_server
class ManyProcesses(OnRedis, unittest.TestCase):
    """Separate processes on one Redis: what the store is for."""

    def together(self, mode, name, *args, processes=4):
        """Run that many workers at the same moment; their results."""
        with tempfile.TemporaryDirectory() as folder:
            command = [sys.executable, WORKER, mode, URL, self.prefix, name, folder]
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
                out = [w.communicate(timeout=60) for w in workers]
            finally:
                for w in workers:
                    if w.poll() is None:
                        w.kill()
                    w.stdout.close()
                    w.stderr.close()
        self.assertEqual([w.returncode for w in workers], [0] * processes, [e for _, e in out])
        return [json.loads(stdout) for stdout, _ in out]

    def test_keepers_in_every_process_keep_min_free_once_between_them(self):
        results = self.together("keep", "agent", 1.5, 5)
        self.assertEqual(sum(r["prewarmed"] for r in results), 5, results)
        self.assertTrue(all(r["stopped"] for r in results), results)
        self.assertEqual(self.new_store("agent").snapshot(ANY, ANY).free, 5)
        # The last one to lead handed the lead over when it stopped.
        meta = f"{self.prefix}:{{agent}}:meta"
        self.assertEqual(self.client.hmget(meta, "leader", "lead_ends"), [None, None])

    def test_processes_never_hold_the_same_session_at_once(self):
        store = self.new_store("agent")
        for i in range(3):  # fewer sessions than processes: they have to take turns
            store.release(store.register(f"s{i}", "setup", time.time(), TTL, 3), time.time())
        results = self.together("borrow", "agent", 300)
        self.assertEqual([(r["shared"], r["stale"]) for r in results], [(0, 0)] * 4)
        self.assertTrue(all(r["borrowed"] > 0 for r in results), results)  # each got a turn
        state = store.snapshot(ANY, ANY)
        self.assertEqual((state.free, state.leased, state.stopping), (3, 0, 0))

    def test_processes_keep_one_rate_of_new_sessions_between_them(self):
        every, at_once, seconds = 0.05, 5, 1.0
        results = self.together("grants", "agent", seconds, every, at_once, processes=3)
        slots = sorted(slot for r in results for slot in r["slots"])
        self.assertTrue(all(r["slots"] for r in results), results)
        # One schedule: no slot given twice, each a full interval after the one before.
        gaps = [later - earlier for earlier, later in itertools.pairwise(slots)]
        self.assertGreaterEqual(min(gaps), every - 1e-6)
        self.assertGreater(len(slots), at_once)  # more than the burst: the rate went on

    def test_a_lease_whose_process_died_is_taken_back_and_its_session_stopped(self):
        [dead] = self.together("crash", "agent", 0.5, processes=1)
        store = self.new_store("agent")
        pool, _, runtime = make(capacity=2, clock=REAL_TIME, store=store)
        lease = pool.acquire()  # the dead process's session is not lent to anyone
        self.assertNotEqual(lease.session_id, dead["session"])
        pool.release(lease)
        deadline = time.monotonic() + 10
        while dead["session"] not in runtime.stopped and time.monotonic() < deadline:
            pool.housekeep()
            time.sleep(0.05)
        self.assertEqual(runtime.stopped, [dead["session"]])
        state = store.snapshot(ANY, ANY)
        self.assertEqual((state.free, state.leased, state.stopping), (1, 0, 0))  # slot is free
        late = Lease(dead["session"], dead["token"], "gone", 0.0, False)
        self.assertEqual(store.release(late, time.time()), "stale")


if __name__ == "__main__":
    unittest.main()
