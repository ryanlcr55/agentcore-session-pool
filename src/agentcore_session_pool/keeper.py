"""Keeper: keeps sessions warm on purpose. Only needed with keep_warm.

The pool takes back expired leases and forgets reclaimed sessions by itself
while it is being borrowed from (every pool.housekeeping_interval_s). What it
cannot do without a clock is act when no traffic comes in: ping idle sessions
and start new ones so at least `min_free` stay lendable. That is the keeper's
job, and the only part of this library that makes sessions live longer than
they otherwise would, i.e. the only part that costs money. Each tick also runs
a housekeeping pass.

Run one keeper per pool. With a shared store, one keeper serves every process,
e.g. a scheduled function that runs one tick at a time.
"""

from __future__ import annotations

import logging
import threading

from .pool import SessionPool

_log = logging.getLogger(__name__)


class Keeper:
    def __init__(self, pool: SessionPool) -> None:
        self.pool = pool

    def tick(self) -> None:
        pool = self.pool
        pool.housekeep()
        now = pool.clock()
        min_free = pool.config.keep_warm.effective_min_free(now)
        if min_free > 0:
            self._keep_warm(min_free, now, *pool.cutoffs(now))
            pool.notify(everyone=True)

    def _keep_warm(self, min_free: int, now: float, idle_cut: float, age_cut: float) -> None:
        pool, store, stats = self.pool, self.pool.store, self.pool.stats
        ttl = pool.config.pool.lease_ttl_s
        due_cut = idle_cut + pool.config.keep_warm.lead_s

        # Lease before pinging so nobody borrows a session mid-ping.
        for lease in store.lease_due(pool.owner, now, ttl, idle_cut, age_cut, due_cut, min_free):
            healthy = True
            try:
                if pool.runtime.ping(lease.session_id):
                    # It had already been reclaimed; the ping just started a new microVM.
                    store.mark_recreated(lease.session_id, pool.clock())
                stats.inc("keepalive_pings")
            except Exception:
                healthy = False
            if store.release(lease, pool.clock(), retire=not healthy) == "retired":
                pool._stop(lease.session_id)

        deficit = min_free - store.snapshot(idle_cut, age_cut).free
        for _ in range(max(0, deficit)):
            fresh = pool._new_session(now)
            if fresh is None:  # at capacity, or the new-session rate limit says wait
                break
            healthy = True
            try:
                pool.runtime.ping(fresh.session_id)
                stats.inc("prewarmed")
            except Exception:
                healthy = False
            if store.release(fresh, pool.clock(), retire=not healthy) == "retired":
                pool._stop(fresh.session_id)

    def run(self, stop: threading.Event, tick_s: float = 5.0) -> None:
        while not stop.is_set():
            try:
                self.tick()
            except Exception:
                # One bad tick (store outage, runtime error) must not end the loop.
                self.pool.stats.inc("housekeeping_errors")
                _log.exception("session pool keeper tick failed; retrying in %.1f s", tick_s)
            stop.wait(tick_s)

    def start(self, tick_s: float = 5.0) -> threading.Event:
        stop = threading.Event()
        threading.Thread(target=self.run, args=(stop, tick_s), daemon=True).start()
        return stop
