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

TTL = 30.0
ROOM = 4  # capacity used by these tests
ANY = float("-inf")  # a cutoff that rules nothing out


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
        st = self.store.snapshot(idle_cutoff, age_cutoff)
        return st.free, st.draining, st.leased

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
        self.store.release(leases[1], 3, retire=True)  # a retired one does not
        self.assertIsNotNone(self.store.register("extra", "a", 4, TTL, ROOM))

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
        self.assertEqual(self.counts(), (0, 0, 0))  # gone: the caller stops it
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
        self.assertEqual(self.store.pop_draining(20, ANY), "stale")
        self.assertIsNone(self.store.pop_draining(20, ANY))  # "fresh" is still lendable
        self.assertEqual(self.counts(idle_cutoff=20), (1, 0, 0))

    def test_pop_draining_removes_a_session_borrowing_found_too_old(self):
        self.add_free("old", created=0, used=95)
        self.assertIsNone(self.borrow(100, age_cutoff=50))
        self.assertEqual(self.store.pop_draining(ANY, 50), "old")
        self.assertEqual(self.counts(), (0, 0, 0))

    def test_retire_removes_a_session(self):
        self.add_free("s1")
        self.assertTrue(self.store.retire("s1"))
        self.assertFalse(self.store.retire("s1"))
        self.assertIsNone(self.borrow(1))

    def test_flush_returns_free_sessions_and_retires_lent_ones_on_return(self):
        self.add_free("free")
        lent = self.add("lent")
        self.assertEqual(self.store.flush(), ["free"])
        self.assertEqual(self.counts(), (0, 0, 1))
        self.assertEqual(self.store.release(lent, 1), "retired")
        self.assertEqual(self.counts(), (0, 0, 0))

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
            w.join(30)
        self.assertEqual(errors, [])
