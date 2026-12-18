"""Keeper: keeps sessions warm on purpose. Only needed with keep_warm.

The pool takes back expired leases and forgets reclaimed sessions by itself
while it is being borrowed from (every pool.housekeeping_interval_s). What it
cannot do without a clock is act when no traffic comes in: ping idle sessions
and start new ones so at least `min_free` stay lendable. That is the keeper's
job, and the only part of this library that makes sessions live longer than
they otherwise would, i.e. the only part that costs money. Each tick also runs
a housekeeping pass.

Keepers that share a store take turns through it: one leads and does the keeping,
the others' ticks do nothing. So every process may start a keeper. A leader that
stops hands the lead over at once; when its process dies, another keeper takes over
once the lead has run out (lead_ttl_s), at its next tick.
"""

from __future__ import annotations

import atexit
import logging
import math
import threading
import uuid

from ._fork import reset_in_forked_child
from ._throttle import Throttled
from .pool import SessionPool
from .stores import StoreUnavailable

_log = logging.getLogger(__name__)

LEAD_TTL_S = 30.0
PING_WARNING_EVERY_S = 30.0  # pings that keep failing are reported this often


def _new_name() -> str:
    return f"keeper-{uuid.uuid4().hex}"


class Keeper:
    def __init__(
        self, pool: SessionPool, *, lead_ttl_s: float = LEAD_TTL_S, name: str | None = None
    ) -> None:
        """lead_ttl_s: how long a lead lasts without a word from its keeper, which
        renews it every tick and before every new session within one. Make it longer
        than the slowest ping, or a keeper still waiting on one loses the lead and the
        next leader starts sessions that turn out to be extra.
        name: keepers with the same name share one lead. Only for keepers that never
        run at the same time, e.g. a function with a concurrency of 1: one that was
        cut off mid-tick then holds up nobody. Left out, every keeper has its own.
        A forked child's copy has its own in any case."""
        if not 0 < lead_ttl_s < math.inf:
            raise ValueError("lead_ttl_s must be a number of seconds > 0")
        self.pool = pool
        self.lead_ttl_s = lead_ttl_s
        self._name = name or _new_name()
        self._init_process_state()
        reset_in_forked_child(self)

    def _reset_after_fork(self) -> None:
        """A forked child is a keeper of its own, given a name or not: it must not take
        its parent's lead for its own, and its parent's thread is not its."""
        self._name = _new_name()
        self._init_process_state()

    def _init_process_state(self) -> None:
        self._leading = False
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._stop_event = threading.Event()
        self._ping_warning = Throttled(PING_WARNING_EVERY_S, self.pool._elapsed)

    def tick(self) -> bool:
        """One round of housekeeping and keeping warm, if this keeper leads or can take
        the lead. False, and nothing done, while another keeper leads. A store that
        cannot be reached raises StoreUnavailable."""
        if not self._take_lead():
            return False
        pool = self.pool
        pool.housekeep()
        now = pool.clock()
        min_free = pool.config.keep_warm.min_free
        if min_free > 0:
            self._keep_warm(min_free, now, *pool._cutoffs(now))
            pool._notify(everyone=True)
        return True

    @property
    def leading(self) -> bool:
        """Whether this keeper led at its latest tick."""
        return self._leading

    def resign(self) -> None:
        """Hand the lead over, e.g. at shutdown, so that another keeper takes it at
        once. run() does this when it stops."""
        try:
            self.pool.store.resign(self._name)
        except StoreUnavailable:  # the lead runs out by itself
            _log.warning("session pool keeper could not hand over its lead", exc_info=True)
        self._now_leading(False)

    def _take_lead(self) -> bool:
        leading = self.pool.store.lead(self._name, self.pool.clock(), self.lead_ttl_s)
        self._now_leading(leading)
        return leading

    def _still_leading(self) -> bool:
        """Within a tick, where a store that fails to answer means: stop here."""
        try:
            return self._take_lead()
        except StoreUnavailable as error:
            self.pool._store_failed(error)
            return False

    def _now_leading(self, leading: bool) -> None:
        if leading != self._leading:
            _log.info(
                "session pool keeper %s %s",
                self._name,
                "now leads" if leading else "no longer leads",
            )
        self._leading = leading

    def _keep_warm(self, min_free: int, now: float, idle_cut: float, age_cut: float) -> None:
        pool, store, stats = self.pool, self.pool.store, self.pool.stats
        ttl = pool.config.pool.lease_ttl_s
        due_cut = idle_cut + pool.config.keep_warm.lead_s

        # Lease before pinging so nobody borrows a session mid-ping. A session leased
        # here is pinged even if the lead is lost meanwhile: given back unpinged, it
        # would count as just used, and be lent as warm after the runtime let it go.
        for lease in store.lease_due(pool.owner, now, ttl, idle_cut, age_cut, due_cut, min_free):
            recreated = self._ping(lease.session_id)
            if recreated is not None:
                stats.inc("keepalive_pings")
            if recreated:  # reclaimed already: the ping just started a new microVM
                self._restart_age(lease.session_id)
            pool.release(lease, healthy=recreated is not None)

        deficit = min_free - store.state(idle_cut, age_cut).free
        for _ in range(max(0, deficit)):
            if not self._still_leading():  # two keepers would both fill the deficit
                break
            fresh = pool._new_session(now)
            if fresh is None:  # at capacity, or the new-session rate limit says wait
                break
            healthy = self._ping(fresh.session_id) is not None
            if healthy:
                stats.inc("prewarmed")
            pool.release(fresh, healthy=healthy)  # a return the store misses is sent again later

    def _ping(self, session_id: str) -> bool | None:
        """Whether the ping landed on a new microVM; None if it failed, which is counted
        and logged once in a while: a ping that never works (a missing permission, an
        agent that cannot answer it) would otherwise only show as sessions stopped."""
        try:
            return self.pool.runtime.ping(session_id)
        except Exception as error:
            self.pool.stats.inc("ping_errors")
            failed = self._ping_warning.due()
            if failed:
                _log.warning(
                    "session pool keeper could not ping %d session(s); latest error: %r. "
                    "Each is stopped rather than lent",
                    failed,
                    error,
                )
            return None

    def run(self, stop: threading.Event, tick_s: float = 5.0) -> None:
        """Tick every tick_s until stop is set, then hand the lead over."""
        self._check(tick_s)
        try:
            while not stop.is_set():
                try:
                    self.tick()
                except Exception:
                    # One bad tick (store outage, runtime error) must not end the loop.
                    self.pool.stats.inc("housekeeping_errors")
                    _log.exception("session pool keeper tick failed; retrying in %.1f s", tick_s)
                stop.wait(tick_s)
        finally:
            self.resign()
            atexit.unregister(self.stop)  # nothing left to stop; let the keeper go

    def start(self, tick_s: float = 5.0) -> threading.Event:
        """run() in a daemon thread, until stop(), or the event it returns is set.
        At exit, stop() is called for you. Raises RuntimeError while this keeper's
        thread is still running, also while it finishes a tick after being told to stop."""
        self._check(tick_s)
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                raise RuntimeError("this keeper is already running")
            self._stop_event = stop = threading.Event()
            self._thread = threading.Thread(
                target=self.run,
                args=(stop, tick_s),
                name="agentcore-session-pool-keeper",
                daemon=True,
            )
            self._thread.start()
        atexit.register(self.stop)
        return stop

    def stop(self, timeout: float = 10.0) -> bool:
        """Stop the thread start() began, after the tick it may be in, and hand the
        lead over. False if that tick was still going when timeout ran out."""
        with self._lock:
            thread = self._thread
            self._stop_event.set()
        if thread is None:
            return True
        if thread is threading.current_thread():
            return False
        thread.join(timeout)
        if thread.is_alive():
            return False
        atexit.unregister(self.stop)
        with self._lock:
            if self._thread is thread:
                self._thread = None
        return True

    def _restart_age(self, session_id: str) -> None:
        try:
            self.pool.store.mark_recreated(session_id, self.pool.clock())
        except StoreUnavailable as error:  # it is then lent a little short of its lifetime
            self.pool._store_failed(error)

    def _check(self, tick_s: float) -> None:
        # A lead shorter than two ticks lapses whenever a tick runs late, and keepers
        # then take turns at random.
        if not 0 < tick_s <= self.lead_ttl_s / 2:
            raise ValueError(
                f"tick_s must be > 0 and at most half of lead_ttl_s ({self.lead_ttl_s:g} s)"
            )
