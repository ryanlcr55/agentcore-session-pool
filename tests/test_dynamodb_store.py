"""DynamoDBStore on DynamoDB Local: the contract every SessionStore meets, what only a
store shared between processes can get wrong, and how DynamoDB's errors reach the pool.

    TEST_DYNAMODB_URL=http://127.0.0.1:8000 pytest tests/test_dynamodb_store.py

Without TEST_DYNAMODB_URL the tests that need a server are skipped. With it, a server
that cannot be reached fails them: CI must not pass by skipping. Each test makes a table
of its own and deletes it afterwards. The credentials are dummies: DynamoDB Local takes
any, and these tests never talk to AWS.
"""

from __future__ import annotations

import itertools
import json
import math
import os
import random
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import uuid
from unittest import mock

import agentcore_session_pool.stores._pause as pause_module
from agentcore_session_pool import Lease, PoolState, StoreBusy, StoreUnavailable
from agentcore_session_pool.limits import Grant
from same_as_memory import SameAsMemoryStore
from store_contract import StoreContract
from support import REAL_TIME, Clock, make

try:
    import boto3
    import botocore.exceptions
except ImportError:  # the base install: nothing here can run
    boto3 = None
else:
    import agentcore_session_pool.stores.dynamodb as dynamodb_store
    from agentcore_session_pool import DynamoDBStore

URL = os.environ.get("TEST_DYNAMODB_URL")
WORKER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dynamodb_worker.py")
ANY = float("-inf")
TTL = 30.0
NOBODY_LISTENS = "http://127.0.0.1:1"
DUMMY = {"aws_access_key_id": "test", "aws_secret_access_key": "test", "region_name": "us-east-1"}

needs_package = unittest.skipUnless(boto3, "boto3 is not installed")
needs_server = unittest.skipUnless(boto3 and URL, "set TEST_DYNAMODB_URL to test on DynamoDB Local")


def dummy_session():
    return boto3.session.Session(**DUMMY)


class OnDynamoDB:
    """Stores on a table of this test's own."""

    def setUp(self):
        self.client = dummy_session().client("dynamodb", endpoint_url=URL)
        self.table = f"pool-test-{uuid.uuid4().hex[:12]}"
        DynamoDBStore(self.client, self.table, name="setup").create_tables()
        self.stores = []
        self.addCleanup(self.drop)
        super().setUp()

    def new_store(self, name=None, **options):
        name = name or uuid.uuid4().hex[:8]
        # As for PostgreSQL: a slow CI runner may miss the default 0.5 s now and then.
        options = {"timeout_s": 5.0, **options}
        store = DynamoDBStore.from_table(
            self.table, name=name, session=dummy_session(), endpoint_url=URL, **options
        )
        self.stores.append(store)
        return store

    def items(self):
        pages = self.client.get_paginator("scan").paginate(TableName=self.table)
        return [item for page in pages for item in page["Items"]]

    def forget(self):
        """Delete every item, as losing the data would."""
        for item in self.items():
            key = {"pool": item["pool"], "sk": item["sk"]}
            self.client.delete_item(TableName=self.table, Key=key)

    def drop(self):
        for store in self.stores:
            store.close()
        self.client.delete_table(TableName=self.table)
        self.client.close()


@needs_server
class DynamoDBStoreContract(OnDynamoDB, StoreContract, unittest.TestCase):
    """The same tests MemoryStore and RedisStore pass."""


@needs_server
class SameAsMemoryStoreOnDynamoDB(OnDynamoDB, SameAsMemoryStore, unittest.TestCase):
    SAME_TOKENS = False  # random numbers, not a count

    def shared_store(self):
        return self.new_store()


@needs_package
class TimesAsKeys(unittest.TestCase):
    """A state's sort key holds a time as text: text order has to be time order, and the
    time has to come back with every digit."""

    def floats(self):
        rng = random.Random(7)
        fixed = [0.0, -0.0, 1e-300, -1e-300, 5e-324, 1.0, -1.0, 1797325008.1234567, 1e15]
        fixed += [math.inf, -math.inf, sys.float_info.max, -sys.float_info.max]
        drawn = [struct.unpack(">d", rng.randbytes(8))[0] for _ in range(4000)]
        drawn += [rng.uniform(1.6e9, 2.2e9) for _ in range(4000)]  # epoch times
        return fixed + [x for x in drawn if not math.isnan(x)]

    def test_text_order_is_time_order(self):
        xs = self.floats()
        by_text = sorted(xs, key=dynamodb_store.time_key)
        by_value = sorted(xs)
        self.assertEqual([x + 0.0 for x in by_text], [x + 0.0 for x in by_value])

    def test_every_digit_comes_back(self):
        for x in self.floats():
            self.assertEqual(dynamodb_store.key_time(dynamodb_store.time_key(x)), x + 0.0)

    def test_the_key_has_a_fixed_width(self):
        self.assertEqual({len(dynamodb_store.time_key(x)) for x in self.floats()}, {16})


@needs_server
class Times(OnDynamoDB, unittest.TestCase):
    """Cutoffs are exact, as with Redis: nothing is rounded on the way through."""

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
        self.assertEqual(store.state(just_before, ANY).free, 1)
        self.assertIsNotNone(store.acquire("b", self.T + 1, TTL, just_before, ANY))

    def test_the_age_cutoff_is_exact(self):
        store = self.new_store()
        store.release(store.register("s1", "a", self.T, TTL, 4), self.T + 1)
        self.assertEqual(store.state(ANY, self.T).free, 0)  # created at the cutoff
        self.assertEqual(store.state(ANY, math.nextafter(self.T, 0)).free, 1)

    def test_a_session_idles_out_at_its_time_and_not_before(self):
        store = self.new_store()
        store.release(store.register("s1", "a", self.T, TTL, 4), self.T)
        self.assertEqual(store.reap(math.nextafter(self.T + 900, 0), 900).idle_gone, [])
        self.assertEqual(store.reap(self.T + 900, 900).idle_gone, ["s1"])

    def test_the_schedule_is_the_same_sum_python_makes(self):
        store = self.new_store()
        first = store.book_grant(self.T, 0.05, 0.0)
        second = store.book_grant(self.T, 0.05, 0.0)
        self.assertEqual((first.wait, first.slot), (0.0, self.T))
        self.assertEqual((second.wait, second.slot), (self.T + 0.05 - self.T, self.T + 0.05))

    def test_a_schedule_far_ahead_of_every_clock_is_not_waited_for(self):
        # Review L2: a machine whose clock ran an hour fast must not stop new sessions
        # everywhere else for an hour.
        store = self.new_store()
        self.assertIsNotNone(store.take_grant(self.T + 3600, 1.0, 0.0))
        self.assertIsNotNone(store.take_grant(self.T, 1.0, 0.0))
        self.assertIsNone(store.take_grant(self.T, 1.0, 0.0))  # and the rate holds again

    def test_bookings_queued_ahead_are_honoured(self):
        store = self.new_store()
        for _ in range(30):  # 30 processes each waiting their turn
            store.book_grant(self.T, 1.0, 4.0)
        self.assertIsNone(store.take_grant(self.T, 1.0, 4.0))
        self.assertAlmostEqual(store.book_grant(self.T, 1.0, 4.0).wait, 26.0)

    def test_the_lead_runs_out_at_its_time(self):
        store = self.new_store()
        self.assertTrue(store.lead("k1", self.T, 30.0))
        self.assertFalse(store.lead("k2", math.nextafter(self.T + 30.0, 0), 30.0))
        self.assertTrue(store.lead("k2", self.T + 30.0, 30.0))


@needs_server
class SentTwice(OnDynamoDB, unittest.TestCase):
    """botocore sends a request again when it got no reply; the copy must not count."""

    def test_a_registration_sent_twice_is_one_lease(self):
        store = self.new_store()
        first = store._register("s1", "a", 5.0, 5.0 + TTL, 4, token=123)
        again = store._register("s1", "a", 5.0, 5.0 + TTL, 4, token=123)  # not "full"
        self.assertEqual(again, first)
        self.assertEqual(store.state(ANY, ANY).leased, 1)
        self.assertIsNotNone(store.register("s2", "a", 5.0, TTL, 2))  # counted once
        self.assertIsNone(store.register("s3", "a", 5.0, TTL, 2))
        self.assertEqual(store.release(again, 6.0), "freed")

    def test_another_registration_of_the_same_session_is_refused(self):
        store = self.new_store()
        store._register("s1", "a", 5.0, 5.0 + TTL, 4, token=123)
        self.assertIsNone(store._register("s1", "a", 5.0, 5.0 + TTL, 4, token=456))

    def test_a_stop_reported_twice_frees_one_slot(self):
        store = self.new_store()
        store.release(store.register("s1", "a", 0, TTL, 2), 1, retire=True)
        store.register("s2", "a", 0, TTL, 2)
        store.stopped("s1")
        store.stopped("s1")
        self.assertIsNotNone(store.register("s3", "a", 2, TTL, 2))
        self.assertIsNone(store.register("s4", "a", 2, TTL, 2))


class SendsTwice:
    """A real client whose next update reaches the table twice, as when botocore
    got no reply and sent it again: the caller sees the copy's answer."""

    def __init__(self, client):
        self.client, self.armed = client, True

    def __getattr__(self, name):
        method = getattr(self.client, name)
        if name != "update_item":
            return method

        def update(**kwargs):
            if self.armed:
                self.armed = False
                method(**kwargs)
            return method(**kwargs)

        return update


@needs_server
class UpdatesSentTwice(OnDynamoDB, unittest.TestCase):
    """CI review: a borrow whose reply was lost left its session lent to no one."""

    def store_sending_twice(self):
        store = self.new_store()
        store._client = SendsTwice(store._client)
        return store

    def test_a_borrow_sent_twice_is_still_lent(self):
        store = self.store_sending_twice()
        store.release(store.register("s1", "a", 0, TTL, 4), 1)
        store._client.armed = True
        lease = store.acquire("a", 2, TTL, ANY, ANY)
        self.assertIsNotNone(lease)
        self.assertEqual(store.release(lease, 3), "freed")
        self.assertEqual(store.state(ANY, ANY).free, 1)

    def test_a_return_sent_twice_is_freed(self):
        store = self.store_sending_twice()
        lease = store.register("s1", "a", 0, TTL, 4)
        store._client.armed = True
        self.assertEqual(store.release(lease, 1), "freed")
        self.assertEqual(store.state(ANY, ANY).free, 1)

    def test_a_retirement_sent_twice_is_retired(self):
        store = self.store_sending_twice()
        lease = store.register("s1", "a", 0, TTL, 4)
        store._client.armed = True
        self.assertEqual(store.release(lease, 1, retire=True), "retired")
        self.assertEqual(store.state(ANY, ANY).stopping, 1)

    def test_a_return_after_someone_else_borrowed_it_is_still_stale(self):
        store = self.new_store()
        lease = store.register("s1", "a", 0, TTL, 4)
        store.release(lease, 1)
        self.assertIsNotNone(store.acquire("b", 2, TTL, ANY, ANY))
        self.assertEqual(store.release(lease, 3), "stale")

    def test_a_second_return_of_the_same_lease_later_is_stale(self):
        store = self.new_store()
        lease = store.register("s1", "a", 0, TTL, 4)
        store.release(lease, 1)
        self.assertEqual(store.release(lease, 2), "stale")


@needs_server
class OnePoolPerName(OnDynamoDB, unittest.TestCase):
    def test_stores_on_the_same_name_are_one_pool(self):
        here, there = self.new_store("agent"), self.new_store("agent")
        here.release(here.register("s1", "a", 0, TTL, 4), 1)
        lease = there.acquire("b", 2, TTL, ANY, ANY)
        self.assertEqual(lease.session_id, "s1")
        self.assertIsNone(here.acquire("a", 3, TTL, ANY, ANY))
        self.assertEqual(here.state(ANY, ANY).leased, 1)

    def test_pools_with_different_names_do_not_mix(self):
        one, other = self.new_store("one"), self.new_store("other")
        one.release(one.register("s1", "a", 0, TTL, 1), 1)
        self.assertIsNone(other.acquire("b", 2, TTL, ANY, ANY))
        self.assertEqual(other.state(ANY, ANY).total, 0)
        self.assertIsNotNone(other.register("s2", "b", 2, TTL, 1))  # its own capacity
        self.assertIsNotNone(one.take_grant(0, 60.0, 0.0))
        self.assertIsNotNone(other.take_grant(0, 60.0, 0.0))  # and its own schedule
        self.assertTrue(one.lead("k1", 0, 30.0))
        self.assertTrue(other.lead("k2", 0, 30.0))  # and its own lead

    def test_a_pool_is_one_partition_key(self):
        store = self.new_store("agent", prefix="p")
        store.release(store.register("s1", "a", 0, TTL, 4), 1)
        store.take_grant(0, 60.0, 0.0)
        store.lead("k", 0, 30.0)
        self.assertEqual({item["pool"]["S"] for item in self.items()}, {"p#agent"})

    def test_a_prefix_with_the_separator_is_refused(self):
        with self.assertRaises(ValueError):
            DynamoDBStore(self.client, self.table, name="agent", prefix="a#b")

    def test_grants_from_before_the_data_was_lost_are_not_honoured(self):
        store = self.new_store()
        old = store.take_grant(0, 60.0, 0.0)
        self.forget()
        new = store.take_grant(0, 60.0, 0.0)
        self.assertNotEqual(new.seq, old.seq)  # the count did not start over
        store.return_grant(old)
        self.assertIsNone(store.take_grant(0, 60.0, 0.0))  # the new grant's slot is still taken

    def test_create_tables_may_run_again(self):
        store = DynamoDBStore(self.client, self.table, name="again")
        store.create_tables()  # the table is there already: nothing to do
        lease = store.register("s1", "me", 1000.0, 60.0, 10)
        self.assertEqual(store.release(lease, 1001.0), "freed")

    def test_create_tables_makes_the_index_the_store_reads(self):
        table = self.client.describe_table(TableName=self.table)["Table"]
        self.assertEqual(table["BillingModeSummary"]["BillingMode"], "PAY_PER_REQUEST")
        [index] = table["LocalSecondaryIndexes"]
        self.assertEqual(index["IndexName"], "by_state")
        keys = [(k["AttributeName"], k["KeyType"]) for k in index["KeySchema"]]
        self.assertEqual(keys, [("pool", "HASH"), ("state_at", "RANGE")])

    def test_a_store_given_its_own_client_works(self):
        store = DynamoDBStore(self.client, self.table, name="agent")
        lease = store.register("s1", "me", 1000.0, 60.0, 10)
        self.assertEqual(store.release(lease, 1001.0), "freed")
        self.assertEqual(store.acquire("b", 1002.0, 60.0, ANY, ANY).session_id, "s1")

    def test_many_sessions_need_more_than_one_page(self):
        self.enterContext(mock.patch.object(dynamodb_store, "_PAGE", 7))
        store = self.new_store()
        leases = [store.register(f"s{i}", "a", 0, 3600.0, 50) for i in range(40)]
        for i, lease in enumerate(leases[:30]):
            store.release(lease, 1 + i)
        self.assertEqual(store.state(ANY, ANY), PoolState(30, 0, 10, 0))
        due = store.lease_due("k", 100, TTL, ANY, ANY, 50, 20)
        self.assertEqual(len(due), 20)
        self.assertEqual(
            sorted(len(x) for x in (store.flush(1000), store.stops_due(2000, 30))), [10, 10]
        )
        self.assertEqual(len(store.reap(10_000, 900).expired_leases), 30)


class Cutting:
    """A real client that, just before its first write, lets someone else act: the
    store's read is then out of date by the time its write arrives."""

    def __init__(self, client, before_write):
        self.client, self.before_write = client, before_write

    def __getattr__(self, name):
        method = getattr(self.client, name)
        if name not in ("update_item", "transact_write_items"):
            return method

        def write(**kwargs):
            cut, self.before_write = self.before_write, None
            if cut is not None:
                cut()
            return method(**kwargs)

        return write


@needs_server
class Races(OnDynamoDB, unittest.TestCase):
    """Another process changes a session between this one's read and its write."""

    def setUp(self):
        super().setUp()
        self.other = self.new_store("agent")

    def cut_in(self, before_write):
        return DynamoDBStore(Cutting(self.client, before_write), self.table, name="agent")

    def test_a_borrow_that_loses_the_newest_session_takes_the_next(self):
        for name, used in [("older", 1), ("newest", 2)]:
            self.other.release(self.other.register(name, "a", 0, TTL, 4), used)
        taken = []
        store = self.cut_in(lambda: taken.append(self.other.acquire("b", 3, TTL, ANY, ANY)))
        self.assertEqual(store.acquire("a", 3, TTL, ANY, ANY).session_id, "older")
        self.assertEqual(taken[0].session_id, "newest")

    def test_a_borrow_that_loses_the_last_session_finds_none(self):
        self.other.release(self.other.register("only", "a", 0, TTL, 4), 1)
        store = self.cut_in(lambda: self.other.acquire("b", 3, TTL, ANY, ANY))
        self.assertIsNone(store.acquire("a", 3, TTL, ANY, ANY))

    def test_a_session_recreated_meanwhile_is_not_set_aside_as_too_old(self):
        self.other.release(self.other.register("s1", "a", 0, TTL, 4), 90)
        store = self.cut_in(lambda: self.other.mark_recreated("s1", 95))
        self.assertIsNone(store.pop_draining(100, ANY, 50))  # it was too old when read
        self.assertEqual(self.other.state(ANY, 50).free, 1)  # not any more

    def test_a_draining_session_taken_meanwhile_is_left_alone(self):
        self.other.release(self.other.register("s1", "a", 0, TTL, 4), 1)
        store = self.cut_in(lambda: self.other.pop_draining(100, 50, ANY))
        self.assertIsNone(store.pop_draining(100, 50, ANY))
        self.assertEqual(self.other.state(ANY, ANY).stopping, 1)

    def test_a_flush_skips_a_session_lent_meanwhile(self):
        self.other.release(self.other.register("s1", "a", 0, TTL, 4), 1)
        store = self.cut_in(lambda: self.other.acquire("b", 2, TTL, ANY, ANY))
        self.assertEqual(store.flush(3), [])
        self.assertEqual(self.other.state(ANY, ANY).leased, 1)

    def test_a_flush_retires_a_session_returned_before_its_doom_was_written(self):
        # Review M1: lent when flush read it, back in the pool when flush marked it.
        lease = self.other.register("x", "a", 0, TTL, 4)
        store = self.cut_in(lambda: self.other.release(lease, 1))
        self.assertEqual(store.flush(2), ["x"])  # the old microVM is not lent again
        self.assertEqual(self.other.state(ANY, ANY).stopping, 1)
        self.assertIsNone(self.other.acquire("b", 3, TTL, ANY, ANY))

    def test_a_flush_dooms_a_session_lent_again_before_its_doom_was_written(self):
        lease = self.other.register("x", "a", 0, TTL, 4)

        def back_and_out_again():
            self.other.release(lease, 1)
            self.again = self.other.acquire("b", 1, TTL, ANY, ANY)

        store = self.cut_in(back_and_out_again)
        self.assertEqual(store.flush(2), [])
        self.assertEqual(self.other.release(self.again, 3), "retired")

    def test_reap_does_not_forget_a_session_lent_meanwhile(self):
        self.other.release(self.other.register("s1", "a", 0, TTL, 4), 1)
        store = self.cut_in(lambda: self.other.acquire("b", 2000, TTL, ANY, ANY))
        self.assertEqual(store.reap(1000, 900).idle_gone, [])
        self.assertEqual(self.other.state(ANY, ANY).leased, 1)


@needs_server
class Herd(OnDynamoDB, unittest.TestCase):
    def test_as_many_borrowers_as_free_sessions_all_get_one(self):
        # Review H1: every borrower raced for the newest session, and those that lost
        # three times went without, though free sessions were left.
        store = self.new_store()
        for n in (8, 16):
            with self.subTest(n=n):
                for i in range(n):
                    store.release(store.register(f"{n}-{i}", "a", 0, 3600.0, 100), 1 + i)
                got, start = [], threading.Barrier(n)

                def borrow(got, start):
                    start.wait()
                    got.append(store.acquire("b", 100, 3600.0, ANY, ANY))

                threads = [threading.Thread(target=borrow, args=(got, start)) for _ in range(n)]
                for thread in threads:
                    thread.start()
                for thread in threads:
                    thread.join(30)
                self.assertEqual(sum(lease is not None for lease in got), n)
                self.assertEqual(len({lease.session_id for lease in got if lease}), n)


class Conflicting:
    """A real client whose transactions on the given sessions collide every time."""

    def __init__(self, client, sessions):
        self.client, self.sessions = client, {f"s#{s}" for s in sessions}

    def __getattr__(self, name):
        return getattr(self.client, name)

    def transact_write_items(self, **kwargs):
        keys = {next(iter(a.values()))["Key"]["sk"]["S"] for a in kwargs["TransactItems"]}
        if keys & self.sessions:
            raise client_error("TransactionCanceledException", reasons=["TransactionConflict"])
        return self.client.transact_write_items(**kwargs)


@needs_server
class Collisions(OnDynamoDB, unittest.TestCase):
    """Real DynamoDB cancels a transaction that collides with another (Local queues them)."""

    def setUp(self):
        super().setUp()
        self.enterContext(mock.patch.object(dynamodb_store, "_sleep", lambda s: None))
        self.store = self.new_store("agent")

    def colliding_on(self, *sessions):
        return DynamoDBStore(Conflicting(self.client, sessions), self.table, name="agent")

    def test_reap_carries_on_past_a_session_it_cannot_forget_now(self):
        for name in "ab":
            self.store.release(self.store.register(name, "x", 0, TTL, 4), 1)
        self.assertEqual(self.colliding_on("a").reap(1000, 900).idle_gone, ["b"])
        self.assertEqual(self.store.reap(1001, 900).idle_gone, ["a"])  # the next pass

    def test_reap_that_could_change_nothing_says_busy(self):
        self.store.release(self.store.register("a", "x", 0, TTL, 4), 1)
        with self.assertRaises(StoreBusy):
            self.colliding_on("a").reap(1000, 900)
        self.assertEqual(self.store.state(ANY, ANY).free, 1)  # still held


def client_error(code, status=400, operation="Query", reasons=None):
    response = {"Error": {"Code": code, "Message": code}, "ResponseMetadata": {}}
    response["ResponseMetadata"]["HTTPStatusCode"] = status
    if reasons is not None:
        response["CancellationReasons"] = [{"Code": reason} for reason in reasons]
    return botocore.exceptions.ClientError(response, operation)


class DeadClient:
    """Stands in for a client whose every call fails the same way, or with error set to
    None answers as an empty table would."""

    def __init__(self, error):
        self.error, self.calls = error, 0

    def _call(self, **kwargs):
        self.calls += 1
        self.fail()
        return {"Items": [], "Count": 0}

    query = get_item = update_item = transact_write_items = delete_item = _call

    def close(self):
        return None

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
    StoreUnavailable (or StoreBusy when DynamoDB is up but throttling), and a table just
    found unreachable is left alone for a moment."""

    def store(self, error, **options):
        client = DeadClient(error)
        return DynamoDBStore(client, "t", name="default", **options), client

    def clock(self):
        clock = Clock(0.0)
        patcher = mock.patch.object(pause_module, "_monotonic", clock)
        patcher.start()
        self.addCleanup(patcher.stop)
        return clock

    def every_call(self, store):
        lease = Lease("s1", 1, "a", TTL, True)
        return [
            lambda: store.acquire("a", 0, TTL, ANY, ANY),
            lambda: store.register("s1", "a", 0, TTL, 4),
            lambda: store.renew(lease, 0, TTL),
            lambda: store.release(lease, 0),
            lambda: store.release(lease, 0, retire=True),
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
            botocore.exceptions.EndpointConnectionError(endpoint_url=NOBODY_LISTENS),
            botocore.exceptions.ReadTimeoutError(endpoint_url=NOBODY_LISTENS),
            client_error("AccessDeniedException"),
            client_error("ThrottlingException"),
            botocore.exceptions.NoCredentialsError(),
        ]
        for error in errors:
            store, _ = self.store(error, outage_pause_s=0)
            for call in self.every_call(store):
                with self.subTest(error=type(error).__name__), self.assertRaises(StoreUnavailable):
                    call()

    def test_throttling_is_busy_not_down(self):
        for code in [
            "ProvisionedThroughputExceededException",
            "ThrottlingException",
            "RequestLimitExceeded",
            "TransactionConflictException",
        ]:
            with self.subTest(code=code):
                store, client = self.store(client_error(code), outage_pause_s=60)
                for _ in range(3):
                    with self.assertRaises(StoreBusy):
                        store.state(ANY, ANY)
                self.assertEqual(client.calls, 3)  # no pause: the next call goes through

    def test_a_transaction_that_keeps_conflicting_is_busy(self):
        self.enterContext(mock.patch.object(dynamodb_store, "_sleep", lambda s: None))
        error = client_error(
            "TransactionCanceledException", reasons=["None", "TransactionConflict"]
        )
        store, client = self.store(error)
        with self.assertRaises(StoreBusy):
            store.register("s1", "a", 0, TTL, 4)
        self.assertGreater(client.calls, 1)  # tried again first

    def test_a_transaction_that_conflicts_once_goes_through(self):
        self.enterContext(mock.patch.object(dynamodb_store, "_sleep", lambda s: None))
        conflict = client_error("TransactionCanceledException", reasons=["TransactionConflict"])
        client = DeadClient(None)
        answers = iter([conflict])

        def transact(**kwargs):
            client.calls += 1
            for error in answers:
                raise error
            return {}

        client.transact_write_items = transact
        store = DynamoDBStore(client, "t", name="default")
        self.assertIsNotNone(store.register("s1", "a", 0, TTL, 4))
        self.assertEqual(client.calls, 2)

    def test_a_busy_answer_ends_the_pause_like_any_answer(self):
        # Review L1: the call that tries again after a pause got an answer (busy), yet
        # the calls after it were still turned away as if DynamoDB were unreachable.
        self.enterContext(mock.patch.object(dynamodb_store, "_sleep", lambda s: None))
        clock = self.clock()
        timeout = botocore.exceptions.ReadTimeoutError(endpoint_url="x")
        store, client = self.store(timeout, outage_pause_s=5)
        with self.assertRaises(StoreUnavailable):
            store.state(ANY, ANY)
        clock.t = 6
        client.error = client_error("TransactionCanceledException", reasons=["TransactionConflict"])
        with self.assertRaises(StoreBusy):
            store.stopped("s1")
        client.error = None
        calls = client.calls
        store.resign("k")  # at once: not "a moment ago"
        self.assertEqual(client.calls, calls + 1)

    def test_a_cancelled_transaction_for_a_reason_other_than_its_conditions_fails(self):
        # Review L3: taken for "the pool is full", the pool would wait for ever.
        error = client_error("TransactionCanceledException", reasons=["ValidationError", "None"])
        store, _ = self.store(error)
        with self.assertRaises(StoreUnavailable) as caught:
            store.register("s1", "a", 0, TTL, 4)
        self.assertNotIsInstance(caught.exception, StoreBusy)

    def test_collisions_are_tried_again_for_a_quarter_second_at_most(self):
        slept = []
        self.enterContext(mock.patch.object(dynamodb_store, "_sleep", slept.append))
        self.enterContext(mock.patch.object(dynamodb_store.random, "uniform", lambda a, b: b))
        conflict = client_error("TransactionCanceledException", reasons=["TransactionConflict"])
        client, answers = DeadClient(None), iter([conflict] * 7)

        def transact(**kwargs):
            client.calls += 1
            for error in answers:
                raise error
            return {}

        client.transact_write_items = transact
        self.assertIsNotNone(
            DynamoDBStore(client, "t", name="default").register("s1", "a", 0, TTL, 4)
        )
        self.assertEqual(client.calls, 8)
        self.assertLessEqual(sum(slept), 0.26)

    def test_a_timeout_stops_the_next_calls_for_a_moment(self):
        for error in [
            botocore.exceptions.ReadTimeoutError(endpoint_url=NOBODY_LISTENS),
            botocore.exceptions.ConnectTimeoutError(endpoint_url=NOBODY_LISTENS),
            botocore.exceptions.EndpointConnectionError(endpoint_url=NOBODY_LISTENS),
            client_error("InternalServerError", status=500),
            client_error("ServiceUnavailable", status=503),
        ]:
            with self.subTest(error=str(error)):
                store, client = self.store(error, outage_pause_s=60)
                for _ in range(3):
                    with self.assertRaises(StoreUnavailable) as caught:
                        store.state(ANY, ANY)
                    self.assertNotIsInstance(caught.exception, StoreBusy)
                self.assertEqual(client.calls, 1)

    def test_an_answer_does_not_stop_the_next_call(self):
        for code in ["AccessDeniedException", "ResourceNotFoundException", "ValidationException"]:
            with self.subTest(code=code):
                store, client = self.store(client_error(code), outage_pause_s=60)
                for _ in range(2):
                    with self.assertRaises(StoreUnavailable):
                        store.state(ANY, ANY)
                self.assertEqual(client.calls, 2)

    def test_it_tries_again_after_a_moment(self):
        clock = self.clock()
        store, client = self.store(
            botocore.exceptions.ReadTimeoutError(endpoint_url="x"), outage_pause_s=5
        )
        for clock.t, tried in [(0, 1), (4.9, 1), (5, 2), (9.9, 2), (10, 3)]:
            with self.assertRaises(StoreUnavailable):
                store.state(ANY, ANY)
            self.assertEqual(client.calls, tried, clock.t)

    def test_while_one_caller_finds_out_the_others_do_not_wait(self):
        clock = self.clock()
        client = SlowDeadClient(botocore.exceptions.ReadTimeoutError(endpoint_url="x"))
        store = DynamoDBStore(client, "t", name="default", outage_pause_s=5)
        with self.assertRaises(StoreUnavailable):
            store.state(ANY, ANY)
        clock.t = 6
        client.hold.clear()
        probe = threading.Thread(target=self.assertRaises, args=(StoreUnavailable, store.flush, 0))
        probe.start()
        self.assertTrue(client.trying.wait(5))
        for _ in range(5):
            with self.assertRaisesRegex(StoreUnavailable, "a moment ago"):
                store.state(ANY, ANY)
        client.hold.set()
        probe.join(5)
        self.assertEqual(client.calls, 2)

    def test_once_it_answers_everyone_goes_through_again(self):
        clock = self.clock()
        store, client = self.store(
            botocore.exceptions.EndpointConnectionError(endpoint_url="x"), outage_pause_s=5
        )
        with self.assertRaises(StoreUnavailable):
            store.state(ANY, ANY)
        client.error = None
        clock.t = 6
        self.assertEqual([store.flush(0) for _ in range(3)], [[]] * 3)

    def test_the_cause_is_kept(self):
        error = client_error("AccessDeniedException")
        store, _ = self.store(error)
        with self.assertRaises(StoreUnavailable) as caught:
            store.state(ANY, ANY)
        self.assertIs(caught.exception.__cause__, error)
        self.assertIn("AccessDeniedException", str(caught.exception))

    def test_a_pool_whose_table_cannot_be_reached_still_serves(self):
        store = DynamoDBStore.from_table(
            "t", name="default", session=dummy_session(), endpoint_url=NOBODY_LISTENS, timeout_s=0.2
        )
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

    def test_a_forked_process_makes_a_client_of_its_own(self):
        store = DynamoDBStore.from_table(
            "t",
            name="default",
            session=dummy_session(),
            endpoint_url=NOBODY_LISTENS,
            outage_pause_s=0,
        )
        parents = store._client
        self.addCleanup(parents.close)
        store._reset_after_fork()  # as a fork does in the child
        store.close()  # nothing of its own yet: the parent's client is left alone
        with self.assertRaises(StoreUnavailable):
            store.state(ANY, ANY)
        self.assertIsNot(store._client, parents)
        self.addCleanup(store.close)

    def test_a_store_given_its_client_before_the_fork_says_so(self):
        client = dummy_session().client("dynamodb", endpoint_url=NOBODY_LISTENS)
        self.addCleanup(client.close)
        store = DynamoDBStore(client, "t", name="default")
        store._reset_after_fork()
        with self.assertRaisesRegex(RuntimeError, "fork"):
            store.state(ANY, ANY)

    def test_from_table_gives_up_quickly(self):
        store = DynamoDBStore.from_table(
            "t",
            name="default",
            session=dummy_session(),
            endpoint_url=NOBODY_LISTENS,
            max_connections=7,
        )
        self.addCleanup(store.close)
        config = store._client.meta.config
        self.assertEqual((config.connect_timeout, config.read_timeout), (0.5, 0.5))
        self.assertEqual(config.retries, {"total_max_attempts": 2, "mode": "standard"})
        self.assertEqual(config.max_pool_connections, 7)


class Unplugged:
    """A real client whose every call times out while down is set."""

    def __init__(self, client):
        self.client, self.down = client, False

    def __getattr__(self, name):
        method = getattr(self.client, name)

        def call(**kwargs):
            if self.down:
                raise botocore.exceptions.ReadTimeoutError(endpoint_url="x")
            return method(**kwargs)

        return call


@needs_server
class AfterAnOutage(OnDynamoDB, unittest.TestCase):
    def test_sessions_returned_while_the_table_was_away_are_lent_again(self):
        client = Unplugged(self.client)
        store = DynamoDBStore(client, self.table, name="p", outage_pause_s=0.05)
        pool, _, runtime = make(capacity=10, clock=REAL_TIME, store=store)
        leases = [pool.acquire() for _ in range(9)]
        client.down = True
        for lease in leases:
            pool.release(lease)
        self.assertEqual(pool.stats.store_errors, 9)
        client.down = False
        time.sleep(0.1)
        again = [pool.acquire() for _ in range(9)]
        self.assertEqual([x.reused for x in again], [False] + [True] * 8)
        self.assertEqual(runtime.stopped, [])
        for lease in again:
            pool.release(lease)
        self.assertEqual(pool.state(), PoolState(free=10, draining=0, leased=0, stopping=0))


@needs_server
class ManyProcesses(OnDynamoDB, unittest.TestCase):
    """Separate processes on one table: what the store is for."""

    def together(self, mode, name, *args, processes=4):
        env = {**os.environ, "AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test"}
        env.pop("AWS_SESSION_TOKEN", None)
        env.pop("AWS_PROFILE", None)
        with tempfile.TemporaryDirectory() as folder:
            command = [sys.executable, WORKER, mode, URL, self.table, name, folder]
            workers = [
                subprocess.Popen(
                    command + [str(a) for a in args],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    env=env,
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
        results = self.together("borrow", "agent", 100)
        self.assertEqual([(r["shared"], r["stale"]) for r in results], [(0, 0)] * 4)
        self.assertTrue(all(r["borrowed"] > 0 for r in results), results)
        state = store.state(ANY, ANY)
        self.assertEqual((state.free, state.leased, state.stopping), (3, 0, 0))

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
