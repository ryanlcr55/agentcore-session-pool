"""A randomized comparison of a store with MemoryStore, for the stores shared between
processes (test_redis_store, test_dynamodb_store)."""

from __future__ import annotations

import random

from agentcore_session_pool import MemoryStore

TTL = 30.0


class SameAsMemoryStore:
    """The same calls, made up at random, to a MemoryStore and a shared store: every
    answer and every count has to match. The contract tests cover what was thought of;
    this covers orders of events that were not.

    Mix it into a TestCase and say how to build the store under test (shared_store);
    a store whose lease tokens are not counted from 1 sets SAME_TOKENS = False."""

    SAME_TOKENS = True

    CAPACITY, IDLE = 6, 900.0

    def test_random_calls_get_the_same_answers(self):
        for seed in range(12):
            with self.subTest(seed=seed):
                self.rng = random.Random(seed)
                self.pair = (MemoryStore(), self.shared_store())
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

    def shared_store(self):
        raise NotImplementedError

    def lease_seen(self, lease):
        token = lease and lease.token if self.SAME_TOKENS else None
        return lease and (lease.session_id, token, lease.expires_at, lease.reused)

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
