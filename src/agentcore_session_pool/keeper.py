"""Keeper: the pool's housekeeping loop.

Always: take back expired leases, forget sessions the runtime already reclaimed.
Only when keep_warm asks for it: ping idle sessions and start new ones so at
least `min_free` stay lendable. That last part is the only thing in this
library that makes sessions live longer than they otherwise would, i.e. the
only part that costs money.

Run one keeper per pool. With a shared store, guard it with a leader lock
(not part of this PoC).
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
        pool, store, stats = self.pool, self.pool.store, self.pool.stats
        cfg = pool.config
        now = pool.clock()
        idle_cut, age_cut = pool.cutoffs(now)

        reaped = store.reap(now, pool.idle_timeout_s)
        for sid in reaped.expired_leases:
            # The holder vanished mid-request and may still be running: never lend
            # this microVM to someone else. Stop it instead.
            stats.inc("lease_expired")
            pool._stop(sid)
        stats.inc("idle_expired", len(reaped.idle_gone))

        if cfg.session.on_retire == "stop":
            while (victim := store.pop_draining(idle_cut, age_cut)) is not None:
                pool._stop(victim)

        min_free = cfg.keep_warm.effective_min_free(now)
        if min_free > 0:
            self._keep_warm(min_free, now, idle_cut, age_cut)
        if reaped.expired_leases or min_free > 0:
            pool.notify()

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
            fresh = pool._register(now)
            if fresh is None:  # at capacity: demand already holds everything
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
                # One bad tick (store outage, runtime error) must not end housekeeping:
                # without the keeper, expired leases would never be taken back.
                self.pool.stats.inc("keeper_errors")
                _log.exception("session pool keeper tick failed; retrying in %.1f s", tick_s)
            stop.wait(tick_s)

    def start(self, tick_s: float = 5.0) -> threading.Event:
        stop = threading.Event()
        threading.Thread(target=self.run, args=(stop, tick_s), daemon=True).start()
        return stop
