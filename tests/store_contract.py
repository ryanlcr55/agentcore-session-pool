"""What every SessionStore must do, whatever it keeps its records in.

Mix StoreContract into a TestCase and say how to build an empty store:

    class MemoryStoreContract(StoreContract, unittest.TestCase):
        def new_store(self):
            return MemoryStore()

The tests call only the SessionStore Protocol and pass every time explicitly,
so the same ones apply to a store shared between processes.
"""

from __future__ import annotations

import threading

from agentcore_session_pool import SessionStore
from agentcore_session_pool.limits import Grant

TTL = 30.0
ROOM = 4  # capacity used by these tests
ANY = float("-inf")  # a cutoff that rules nothing out
# What every store implements. retire() was dropped (2026-12-16): the pool never called it.
PROTOCOL = {
    "acquire", "register", "renew", "release", "pop_draining", "stopped", "stops_due",
    "lease_due", "reap", "mark_recreated", "flush", "state",
    "take_grant", "book_grant", "return_grant", "lead", "resign",
}  # fmt: skip


class StoreContract:
    def new_store(self):
        raise NotImplementedError

    def setUp(self):
        self.store = self.new_store()

    def add(self, session_id, now=0.0, owner="a"):
        """Register a new session; it starts out leased."""
        lease = self.store.register(session_id, owner, now, TTL, ROOM)
        self.assertIsNotNone(lease)
        return lease

    def add_free(self, session_id, created=0.0, used=0.0):
        """A session created at `created` and last returned at `used`."""
        self.assertEqual(self.store.release(self.add(session_id, created), used), "freed")

    def borrow(self, now, idle_cutoff=ANY, age_cutoff=ANY, owner="b"):
        return self.store.acquire(owner, now, TTL, idle_cutoff, age_cutoff)

    def counts(self, idle_cutoff=ANY, age_cutoff=ANY):
        st = self.store.state(idle_cutoff, age_cutoff)
        return st.free, st.draining, st.leased

    def stopping(self):
        """Sessions on their way out: no longer lent, still holding a slot."""
        return self.store.state(ANY, ANY).stopping

    # -- borrowing --------------------------------------------------------
    def test_an_empty_store_lends_nothing(self):
        self.assertIsNone(self.borrow(0))
        self.assertEqual(self.counts(), (0, 0, 0))

    def test_a_new_session_starts_leased_to_its_creator(self):
        lease = self.add("s1", now=5, owner="a")
        self.assertEqual((lease.session_id, lease.owner), ("s1", "a"))
        self.assertFalse(lease.reused)
        self.assertTrue(lease.managed)
        self.assertEqual(lease.expires_at, 5 + TTL)
        self.assertEqual(self.counts(), (0, 0, 1))
        self.assertIsNone(self.borrow(6))  # nobody else can have it

    def test_register_stops_at_capacity(self):
        leases = [self.add(f"s{i}") for i in range(ROOM)]
        self.assertIsNone(self.store.register("extra", "a", 0, TTL, ROOM))
        self.store.release(leases[0], 1)  # a free session still holds its slot
        self.assertIsNone(self.store.register("extra", "a", 2, TTL, ROOM))
        self.store.release(leases[1], 3, retire=True)  # nor does one that is being stopped
        self.assertIsNone(self.store.register("extra", "a", 4, TTL, ROOM))
        self.store.stopped(leases[1].session_id)  # gone at the runtime: its slot is free
        self.assertIsNotNone(self.store.register("extra", "a", 5, TTL, ROOM))

    def test_the_same_session_is_not_registered_twice(self):
        self.add("s1")
        self.assertIsNone(self.store.register("s1", "a", 1, TTL, ROOM))

    def test_a_returned_session_is_lent_again(self):
        first = self.add("s1")
        self.assertEqual(self.store.release(first, 10), "freed")
        self.assertEqual(self.counts(), (1, 0, 0))
        again = self.borrow(11)
        self.assertEqual(again.session_id, "s1")
        self.assertTrue(again.reused)
        self.assertEqual(again.owner, "b")
        self.assertEqual(again.expires_at, 11 + TTL)
        self.assertNotEqual(again.token, first.token)
        self.assertIsNone(self.borrow(12))

    def test_the_most_recently_returned_is_lent_first(self):
        leases = {name: self.add(name) for name in "abc"}
        for now, name in enumerate("bca", start=10):
            self.store.release(leases[name], now)
        order = [self.borrow(20).session_id for _ in range(3)]
        self.assertEqual(order, ["a", "c", "b"])

    def test_a_session_idle_past_the_cutoff_is_not_lent(self):
        self.add_free("stale", used=10)
        self.add_free("fresh", used=50)
        self.assertEqual(self.counts(idle_cutoff=20), (1, 1, 0))
        self.assertEqual(self.borrow(60, idle_cutoff=20).session_id, "fresh")
        self.assertIsNone(self.borrow(60, idle_cutoff=20))

    def test_a_session_older_than_the_cutoff_is_not_lent(self):
        self.add_free("young", created=80, used=90)
        self.add_free("old", created=0, used=95)  # more recently used, but too old
        self.assertEqual(self.counts(age_cutoff=50), (1, 1, 0))
        self.assertEqual(self.borrow(100, age_cutoff=50).session_id, "young")
        self.assertIsNone(self.borrow(100, age_cutoff=50))

    # -- leases and fencing tokens ----------------------------------------
    def test_release_frees_or_retires(self):
        self.assertEqual(self.store.release(self.add("kept"), 1), "freed")
        self.assertEqual(self.store.release(self.add("broken"), 1, retire=True), "retired")
        self.assertEqual(self.counts(), (1, 0, 0))
        self.assertEqual(self.borrow(2).session_id, "kept")

    def test_a_lease_that_was_given_up_no_longer_works(self):
        lease = self.add("s1")
        self.store.release(lease, 1)
        self.assertEqual(self.store.release(lease, 2), "stale")
        self.assertFalse(self.store.renew(lease, 2, TTL))

    def test_a_stale_holder_cannot_touch_a_session_lent_to_someone_else(self):
        old = self.add("s1")
        self.store.release(old, 1)
        current = self.borrow(2)
        self.assertEqual(self.store.release(old, 3, retire=True), "stale")
        self.assertFalse(self.store.renew(old, 3, TTL))
        self.assertEqual(self.counts(), (0, 0, 1))  # still lent to the current holder
        self.assertEqual(self.store.release(current, 4), "freed")

    def test_reap_takes_back_a_lease_nobody_renewed(self):
        lease = self.add("s1", now=0)
        self.assertEqual(self.store.reap(TTL - 1, 900).expired_leases, [])
        self.assertEqual(self.store.reap(TTL + 1, 900).expired_leases, ["s1"])
        self.assertEqual(self.counts(), (0, 0, 0))  # never lent again: the caller stops it
        self.assertEqual(self.stopping(), 1)
        self.assertEqual(self.store.release(lease, TTL + 2), "stale")
        self.assertFalse(self.store.renew(lease, TTL + 2, TTL))

    def test_renew_extends_a_lease(self):
        lease = self.add("s1", now=0)
        self.assertTrue(self.store.renew(lease, 20, TTL))
        self.assertEqual(self.store.reap(TTL + 1, 900).expired_leases, [])
        self.assertEqual(self.store.reap(20 + TTL + 1, 900).expired_leases, ["s1"])

    # -- sessions on their way out ----------------------------------------
    def test_reap_forgets_sessions_the_runtime_has_reclaimed(self):
        self.add_free("gone", used=0)
        self.add_free("alive", used=500)
        reaped = self.store.reap(1000, 900)
        self.assertEqual((reaped.idle_gone, reaped.expired_leases), (["gone"], []))
        self.assertEqual(self.borrow(1001).session_id, "alive")

    def test_pop_draining_removes_sessions_too_idle_to_lend(self):
        self.add_free("stale", used=10)
        self.add_free("fresh", used=50)
        self.assertEqual(self.store.pop_draining(60, 20, ANY), "stale")
        self.assertIsNone(self.store.pop_draining(60, 20, ANY))  # "fresh" is still lendable
        self.assertEqual(self.counts(idle_cutoff=20), (1, 0, 0))
        self.assertEqual(self.stopping(), 1)

    def test_pop_draining_removes_a_session_borrowing_found_too_old(self):
        self.add_free("old", created=0, used=95)
        self.assertIsNone(self.borrow(100, age_cutoff=50))
        self.assertEqual(self.store.pop_draining(100, ANY, 50), "old")
        self.assertEqual(self.counts(), (0, 0, 0))
        self.assertEqual(self.stopping(), 1)

    def test_a_session_found_too_old_stays_on_its_way_out(self):
        self.add_free("old", created=0, used=95)
        self.assertIsNone(self.borrow(100, age_cutoff=50))
        self.store.mark_recreated("old", 100)  # a late report from its last holder
        self.assertEqual(self.counts(age_cutoff=50), (0, 1, 0))  # not lent, so not lendable
        self.assertIsNone(self.borrow(101, age_cutoff=50))
        self.assertEqual(self.store.pop_draining(101, ANY, 50), "old")

    def test_it_has_every_method_the_protocol_asks_for(self):
        asked = {n for n, v in vars(SessionStore).items() if callable(v) and n[0] != "_"}
        self.assertEqual(asked, PROTOCOL)  # a store writer implements exactly these
        self.assertEqual(
            [n for n in sorted(asked) if not callable(getattr(self.store, n, None))], []
        )

    def test_flush_returns_free_sessions_and_retires_lent_ones_on_return(self):
        self.add_free("free")
        lent = self.add("lent")
        self.assertEqual(self.store.flush(1), ["free"])
        self.assertEqual(self.counts(), (0, 0, 1))
        self.assertEqual(self.store.release(lent, 2), "retired")
        self.assertEqual(self.counts(), (0, 0, 0))
        self.assertEqual(self.stopping(), 2)  # both wait for their stop

    # -- sessions being stopped -------------------------------------------
    def test_a_session_being_stopped_keeps_its_slot_until_it_is_gone(self):
        for i in range(ROOM):
            self.add_free(f"s{i}")
        self.assertEqual(self.store.pop_draining(10, 5, ANY), "s0")  # still alive at the runtime
        self.assertIsNone(self.store.register("extra", "a", 11, TTL, ROOM))
        self.store.stopped("s0")
        self.assertEqual(self.stopping(), 0)
        self.assertIsNotNone(self.store.register("extra", "a", 12, TTL, ROOM))

    def test_a_session_being_stopped_is_never_lent(self):
        self.store.release(self.add("s1"), 1, retire=True)
        self.assertIsNone(self.borrow(2))
        self.assertEqual(self.store.lease_due("keeper", 2, TTL, ANY, ANY, 2, 5), [])
        self.assertIsNone(self.store.pop_draining(2, ANY, ANY))  # already taken out

    def test_stopped_only_removes_sessions_being_stopped(self):
        self.add_free("idle")
        lent = self.add("lent")
        for session_id in ("idle", "lent", "unknown"):
            self.store.stopped(session_id)  # a late or mistaken report changes nothing
        self.assertEqual(self.counts(), (1, 0, 1))
        self.assertEqual(self.store.release(lent, 1), "freed")

    def test_a_stop_nobody_confirmed_comes_due_again(self):
        self.store.release(self.add("s1"), 10, retire=True)  # whoever retired it tries first
        self.assertEqual(self.store.stops_due(39, 30), [])
        self.assertEqual(self.store.stops_due(40, 30), ["s1"])  # it never reported back
        self.assertEqual(self.store.stops_due(41, 30), [])  # the new attempt gets its time too
        self.assertEqual(self.store.stops_due(70, 30), ["s1"])
        self.store.stopped("s1")
        self.assertEqual(self.store.stops_due(500, 30), [])

    def test_every_way_out_starts_the_wait_for_a_stop(self):
        self.add_free("idle", used=0)
        self.add_free("flushed", used=5)
        self.add("expired", now=0)
        retired = self.add("retired", now=0)
        self.assertEqual(self.store.reap(TTL - 1, 900).expired_leases, [])
        self.assertEqual(self.store.release(retired, TTL - 1, retire=True), "retired")
        self.assertEqual(self.store.pop_draining(TTL, 1, ANY), "idle")
        self.assertEqual(self.store.reap(TTL, 900).expired_leases, ["expired"])
        self.assertEqual(self.store.flush(TTL), ["flushed"])
        self.assertEqual(self.store.stops_due(TTL + 9, 10), ["retired"])
        self.assertEqual(sorted(self.store.stops_due(TTL + 10, 10)), ["expired", "flushed", "idle"])

    def test_reap_gives_up_a_stop_once_the_session_has_idled_out(self):
        self.store.release(self.add("s1"), 100, retire=True)  # in use until now
        self.assertEqual(self.store.reap(999, 900).stops_abandoned, [])
        self.assertEqual(self.stopping(), 1)
        self.assertEqual(self.store.reap(1000, 900).stops_abandoned, ["s1"])
        self.assertEqual(self.stopping(), 0)
        self.assertEqual(self.store.stops_due(2000, 30), [])

    def test_a_session_taken_out_while_free_idles_out_from_its_last_use(self):
        self.add_free("idle", used=0)
        self.assertEqual(self.store.pop_draining(500, 1, ANY), "idle")
        self.assertEqual(self.store.reap(899, 900).stops_abandoned, [])
        self.assertEqual(self.store.reap(900, 900).stops_abandoned, ["idle"])  # not 500 + 900

    def test_a_session_being_stopped_is_not_revived(self):
        lease = self.add("s1")
        self.store.release(lease, 1, retire=True)
        self.store.mark_recreated("s1", 2)  # a late report from its last holder
        self.assertEqual(self.store.release(lease, 3), "stale")
        self.assertIsNone(self.borrow(4))
        self.assertEqual((self.counts(), self.stopping()), ((0, 0, 0), 1))

    def test_every_slot_comes_back_whichever_way_its_session_went(self):
        self.add_free("drained", used=0)
        self.add_free("idles out", used=5)
        self.store.release(self.add("stopped"), 0, retire=True)
        self.store.release(self.add("never stopped"), 0, retire=True)
        self.assertEqual(self.store.pop_draining(6, 1, ANY), "drained")
        self.store.stopped("stopped")
        self.store.stopped("drained")
        reaped = self.store.reap(905, 900)
        self.assertEqual(reaped.idle_gone, ["idles out"])
        self.assertEqual(reaped.stops_abandoned, ["never stopped"])
        self.assertEqual(self.store.state(ANY, ANY).total, 0)
        for i in range(ROOM):
            self.add(f"new{i}", now=906)
        self.assertIsNone(self.store.register("one too many", "a", 906, TTL, ROOM))

    def test_a_recreated_session_counts_as_new(self):
        self.add_free("s1", created=0, used=90)
        lease = self.borrow(91)
        self.store.mark_recreated("s1", 91)  # its holder found it on a new microVM
        self.store.release(lease, 92)
        self.assertEqual(self.borrow(100, age_cutoff=50).session_id, "s1")  # not too old now

    # -- keep-warm --------------------------------------------------------
    def due(self, due_cutoff, keep):
        leases = self.store.lease_due("keeper", 100, TTL, ANY, ANY, due_cutoff, keep)
        return sorted(lease.session_id for lease in leases)

    def test_lease_due_leases_the_sessions_about_to_idle_out(self):
        for name, used in [("a", 10), ("b", 50), ("c", 90)]:
            self.add_free(name, used=used)
        self.assertEqual(self.due(due_cutoff=60, keep=3), ["a", "b"])
        self.assertEqual(self.counts(), (1, 0, 2))  # leased, so nobody borrows them mid-ping
        self.assertEqual(self.borrow(101).session_id, "c")

    def test_lease_due_looks_only_at_the_most_recently_used(self):
        for name, used in [("a", 10), ("b", 50), ("c", 90)]:
            self.add_free(name, used=used)
        self.assertEqual(self.due(due_cutoff=60, keep=1), [])  # "c" alone, and it is not due
        self.assertEqual(self.due(due_cutoff=60, keep=2), ["b"])  # "a" is left to idle out

    # -- the rate of new sessions -----------------------------------------
    def grant(self, now, every=0.1, at_once=1, book=False):
        """Ask for a new-session grant: one per `every` seconds, `at_once` in a burst."""
        ask = self.store.book_grant if book else self.store.take_grant
        return ask(now, every, (at_once - 1) * every)

    def test_grants_come_one_per_interval(self):
        self.assertEqual(self.grant(100).wait, 0)
        self.assertIsNone(self.grant(100))
        self.assertIsNone(self.grant(100.09))
        self.assertEqual(self.grant(100.1).wait, 0)

    def test_a_burst_is_granted_at_once_then_the_rate_applies(self):
        for rate, at_once in [(20, 5), (20, 20), (20, 25), (1000, 50)]:  # sums of floats
            with self.subTest(rate=rate, at_once=at_once):
                self.store = self.new_store()
                took = [self.grant(7, 1 / rate, at_once) for _ in range(at_once + 3)]
                self.assertEqual(sum(g is not None for g in took), at_once)

    def test_unused_time_does_not_pile_up_beyond_the_burst(self):
        self.assertIsNotNone(self.grant(0, at_once=3))
        took = [self.grant(1000, at_once=3) for _ in range(6)]  # long idle since
        self.assertEqual(sum(g is not None for g in took), 3)

    def test_a_booked_grant_says_how_long_to_wait(self):
        self.assertEqual(self.grant(50, book=True).wait, 0)  # one was free right away
        self.assertAlmostEqual(self.grant(50, book=True).wait, 0.1)
        self.assertAlmostEqual(self.grant(50, book=True).wait, 0.2)
        self.assertIsNone(self.grant(50.25))  # all taken up to 50.3
        self.assertEqual(self.grant(50.3).wait, 0)

    def test_the_latest_grant_can_be_returned(self):
        grant = self.grant(10)
        self.assertIsNone(self.grant(10))
        self.store.return_grant(grant)
        self.assertIsNotNone(self.grant(10))

    def test_an_earlier_grant_cannot_be_returned(self):
        first = self.grant(10, book=True)
        self.grant(10, book=True)  # someone booked after it
        self.store.return_grant(first)  # its slot would be handed out twice
        self.assertAlmostEqual(self.grant(10, book=True).wait, 0.2)

    def test_a_return_sent_twice_frees_the_slot_once(self):
        # A client that got no reply sends the return again. By then someone else may
        # hold the slot it freed the first time.
        grant = self.grant(10)
        self.store.return_grant(grant)
        self.assertIsNotNone(self.grant(10))  # another caller takes the freed slot
        self.store.return_grant(grant)  # the retry
        self.assertIsNone(self.grant(10))

    def test_returning_a_grant_twice_does_not_return_the_one_before_it(self):
        self.grant(10, book=True)
        second = self.grant(10, book=True)  # waits 0.1
        self.store.return_grant(second)
        self.store.return_grant(second)
        self.assertAlmostEqual(self.grant(10, book=True).wait, 0.1)

    def test_a_grant_the_store_never_made_changes_nothing(self):
        # Left over from before the store lost its data, or never from a store at all.
        for stray in [Grant(0.0, 10.0**9), Grant(0.0, 10.0**9, seq=1)]:
            self.store.return_grant(stray)
        self.assertEqual(self.grant(10).wait, 0)

    def test_grants_are_told_apart(self):
        first = self.grant(10)
        self.store.return_grant(first)
        again = self.grant(10)  # the same slot, a different grant
        self.assertEqual((again.slot, again.wait), (first.slot, first.wait))
        self.assertNotEqual(again, first)

    def test_concurrent_callers_share_one_burst(self):
        won, lock = [], threading.Lock()

        def take(i):
            if self.grant(5, every=1, at_once=ROOM) is not None:
                with lock:
                    won.append(i)

        self.run_together(take, 32)
        self.assertEqual(len(won), ROOM)

    # -- many callers at once ---------------------------------------------
    def test_concurrent_registers_stop_at_capacity(self):
        won, lock = [], threading.Lock()

        def register(i):
            lease = self.store.register(f"s{i}", "a", 0, TTL, ROOM)
            if lease is not None:
                with lock:
                    won.append(lease.session_id)

        self.run_together(register, 32)
        self.assertEqual(len(won), ROOM)
        self.assertEqual(self.counts(), (0, 0, ROOM))

    def test_sessions_never_outnumber_capacity_while_some_are_being_stopped(self):
        most, lock = [0], threading.Lock()

        def churn(i):
            for step in range(100):
                lease = self.store.register(f"s{i}-{step}", "a", step, TTL, ROOM)
                if lease is None:
                    continue
                st = self.store.state(ANY, ANY)
                with lock:
                    most[0] = max(most[0], st.total)
                self.assertEqual(self.store.release(lease, step, retire=True), "retired")
                self.store.stopped(lease.session_id)

        self.run_together(churn, 16)
        self.assertLessEqual(most[0], ROOM)
        self.assertEqual(self.store.state(ANY, ANY).total, 0)

    def test_concurrent_borrowers_never_share_a_session(self):
        for i in range(ROOM):
            self.add_free(f"s{i}")
        in_use, shared, lock = set(), [], threading.Lock()

        def churn(i):
            for step in range(200):
                lease = self.borrow(1 + step, owner=f"t{i}")
                if lease is None:
                    continue
                with lock:
                    if lease.session_id in in_use:
                        shared.append(lease.session_id)
                    in_use.add(lease.session_id)
                with lock:
                    in_use.discard(lease.session_id)
                self.assertEqual(self.store.release(lease, 1 + step), "freed")

        self.run_together(churn, 16)
        self.assertEqual(shared, [])
        self.assertEqual(self.counts(), (ROOM, 0, 0))

    def run_together(self, work, threads):
        errors = []

        def guarded(i):
            try:
                work(i)
            except BaseException as e:  # an assertion in a thread must fail the test
                errors.append(e)

        workers = [threading.Thread(target=guarded, args=(i,)) for i in range(threads)]
        for w in workers:
            w.start()
        for w in workers:
            w.join(300)
        # Checking the store while a worker still holds a lease would fail for the wrong
        # reason: CI run 3 did so after the 30 s this used to wait on a slow runner.
        self.assertEqual([w.name for w in workers if w.is_alive()], [])
        self.assertEqual(errors, [])

    # -- the keeper's lead ------------------------------------------------
    def test_one_holder_leads_at_a_time(self):
        self.assertTrue(self.store.lead("k1", 0.0, 30.0))
        self.assertFalse(self.store.lead("k2", 1.0, 30.0))
        self.assertTrue(self.store.lead("k1", 10.0, 30.0))  # kept: now until 40
        self.assertFalse(self.store.lead("k2", 39.0, 30.0))
        self.assertTrue(self.store.lead("k2", 40.0, 30.0))  # k1's ran out
        self.assertFalse(self.store.lead("k1", 41.0, 30.0))

    def test_a_lead_given_up_can_be_taken_at_once(self):
        self.assertTrue(self.store.lead("k1", 0.0, 30.0))
        self.store.resign("k1")
        self.assertTrue(self.store.lead("k2", 1.0, 30.0))

    def test_only_the_holder_can_give_up_the_lead(self):
        self.assertTrue(self.store.lead("k1", 0.0, 30.0))
        self.store.resign("k2")
        self.store.resign("k2")
        self.assertFalse(self.store.lead("k2", 1.0, 30.0))

    def test_the_lead_leaves_the_sessions_alone(self):
        self.add_free("s1")
        self.assertTrue(self.store.lead("k1", 0.0, 30.0))
        self.assertEqual((self.counts(), self.stopping()), ((1, 0, 0), 0))
        self.assertEqual(self.store.flush(1.0), ["s1"])
        self.assertFalse(self.store.lead("k2", 2.0, 30.0))  # a flush keeps the lead
        self.store.resign("k1")
        self.assertEqual((self.counts(), self.stopping()), ((0, 0, 0), 1))
