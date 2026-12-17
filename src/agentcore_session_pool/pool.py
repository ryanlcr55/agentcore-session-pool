"""SessionPool: lend AgentCore Runtime sessions like pooled connections.

Only for stateless agents: successive borrowers share one microVM.

No lock is held across I/O: store calls, StopRuntimeSession and user callbacks
all run without one. The one condition variable only parks waiting callers.
"""

from __future__ import annotations

import enum
import functools
import logging
import math
import random
import threading
import time
import uuid
from collections import deque
from collections.abc import Callable
from types import TracebackType

from ._aio import in_thread
from ._fork import reset_in_forked_child
from .background import Background
from .config import Config
from .limits import Grant, limiter
from .metrics import Stats
from .runtime import RuntimeClient
from .stores import Lease, MemoryStore, PoolState, SessionStore, StoreBusy, StoreUnavailable

_log = logging.getLogger(__name__)

# A shared store is polled for releases made in other processes: by one waiter per
# process at a time (the others sleep until a release here or their turn), this soon,
# doubling up to POLL_MAX_S. A process-local store needs no polling: every release comes
# through notify(). LOCAL_RECHECK_S is only a safety net there, and NOT_POLLING_RECHECK_S
# for the waiters on a shared store whose turn it is not.
POLL_MIN_S = 0.025
POLL_MAX_S = 0.1
LOCAL_RECHECK_S = 1.0
NOT_POLLING_RECHECK_S = 5.0
SATURATED_CALLBACK_EVERY_S = 1.0
STOP_RETRY_S = 30.0  # a stop not confirmed after this long is made again, by any process
STORE_WARNING_EVERY_S = 30.0  # a store that keeps failing is reported this often


class PoolExhausted(Exception):
    """No session could be had within acquire_timeout_s (or too many callers were waiting)."""


def new_session_id() -> str:
    return f"pool-{uuid.uuid4().hex}"  # AgentCore needs >= 33 characters; this is 37


class Borrowed:
    """What `with pool.session()` yields."""

    def __init__(self, pool: SessionPool, lease: Lease) -> None:
        self._pool, self.lease = pool, lease
        self.id = lease.session_id
        self.healthy = True

    def report(self, cold: bool | None) -> None:
        self._pool.report(self.lease, cold)

    def renew(self) -> bool:
        return self._pool.renew(self.lease)

    async def report_async(self, cold: bool | None) -> None:
        await self._pool.report_async(self.lease, cold)

    async def renew_async(self) -> bool:
        return await self._pool.renew_async(self.lease)


class _Session:
    """What pool.session() returns: `with` it, or `async with` it in a coroutine."""

    def __init__(self, pool: SessionPool, timeout: float | None) -> None:
        self._pool, self._timeout = pool, timeout
        self._borrowed: Borrowed | None = None

    def __enter__(self) -> Borrowed:
        self._not_in_use()
        self._borrowed = Borrowed(self._pool, self._pool.acquire(self._timeout))
        return self._borrowed

    def __exit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        b = self._finished(kind)
        self._pool.release(b.lease, healthy=b.healthy)

    async def __aenter__(self) -> Borrowed:
        self._not_in_use()
        self._borrowed = Borrowed(self._pool, await self._pool.acquire_async(self._timeout))
        return self._borrowed

    async def __aexit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        b = self._finished(kind)
        await self._pool.release_async(b.lease, healthy=b.healthy)

    def _not_in_use(self) -> None:
        if self._borrowed is not None:
            raise RuntimeError("this session block is in use: call pool.session() again")

    def _finished(self, kind: type[BaseException] | None) -> Borrowed:
        b, self._borrowed = self._borrowed, None
        assert b is not None, "a session is returned only after it was borrowed"
        if kind is not None:  # unknown state after an error, cancellation included
            b.healthy = False  # don't lend it again
        return b


class _Blocked(enum.Enum):
    FULL = "full"  # every slot is taken
    RATE = "rate"  # a new session would be allowed, but not this soon
    BUSY = "busy"  # the store is up but could not take the call in time


class SessionPool:
    def __init__(
        self,
        config: Config,
        runtime: RuntimeClient,
        store: SessionStore | None = None,
        clock: Callable[[], float] | None = None,
        owner: str | None = None,
        background_threads: int = 2,
    ) -> None:
        """background_threads run StopRuntimeSession calls and housekeeping off the
        request path; 0 runs them inline in whichever call caused them.
        clock replaces every time source the pool reads, for tests and simulations;
        a blocked acquire() still sleeps in real time."""
        self.config = config.validate()
        self.runtime = runtime
        self.store: SessionStore = store if store is not None else MemoryStore()
        self._shared_store = getattr(self.store, "shared", True)
        # Lease times are wall time: they are compared across processes. Intervals and
        # the rate limit use a monotonic timer, so a stepped wall clock cannot stall them.
        self.clock = clock or time.time
        self._elapsed = clock or time.monotonic
        self.owner = owner or f"pool-{uuid.uuid4().hex[:8]}"
        self.stats = Stats()
        p = config.pool
        if self._shared_store:
            # The processes on this store keep the rate together, on its schedule and by
            # the time its leases run on.
            self._limiter = limiter(
                p.max_new_sessions_per_s, p.new_session_burst, self.clock, shared=self.store
            )
        else:
            self._limiter = limiter(p.max_new_sessions_per_s, p.new_session_burst, self._elapsed)
        self._background = Background(background_threads)
        self._last_housekeeping = self._elapsed()
        self._last_callback = -math.inf
        self._saturated_cbs: list[Callable[[PoolState], object]] = []
        self._init_process_state()
        reset_in_forked_child(self)

        s = config.session
        if s.idle_timeout_s is None or s.max_lifetime_s is None:
            idle, life = runtime.get_lifecycle()  # "auto": never drift from the runtime's settings
        else:
            idle, life = s.idle_timeout_s, s.max_lifetime_s
        self.idle_timeout_s = s.idle_timeout_s or idle
        self.max_lifetime_s = s.max_lifetime_s or life
        config.validate_lifecycle(self.idle_timeout_s, self.max_lifetime_s)

    def _init_process_state(self) -> None:
        self._cond = threading.Condition()
        self._waiting = 0
        self._permits = 0  # releases not yet acted on by a waiter: one retry each
        self._booking: Grant | None = None  # the waiters' next new-session grant
        self._booking_on_its_way = False  # a waiter is asking the limiter for it
        self._booking_due = 0.0  # time.monotonic() at which it may be used
        self._alarm_for: Grant | None = None  # the booking a parked waiter sleeps towards
        self._poller: object | None = None  # the waiter whose turn it is to poll the store
        self._stops_lock = threading.Lock()
        self._stops_under_way: set[str] = set()  # queued or running in this process
        self._stop_errors_unreported = 0
        self._last_stop_warning = -math.inf
        self._returns_lock = threading.Lock()
        # Returns the store could not be told of: (lease, returned at, retire).
        self._returns_owed: deque[tuple[Lease, float, bool]] = deque()
        self._settling_queued = False
        self._store_warning_lock = threading.Lock()
        # Per kind of trouble, busy or down, so that one does not hide the other.
        self._store_errors_unreported = {False: 0, True: 0}
        self._last_store_warning = {False: -math.inf, True: -math.inf}
        self._housekeeping_lock = threading.Lock()
        self._housekeeping_queued = False
        self._callback_lock = threading.Lock()

    def _reset_after_fork(self) -> None:
        """In a forked child, the parent's waiters and threads don't exist."""
        self._init_process_state()
        self.stats._reset_after_fork()
        self._limiter._reset_after_fork()
        self._background._reset_after_fork()

    # -- lendability ----------------------------------------------------
    def cutoffs(self, now: float) -> tuple[float, float]:
        """A session is lendable if last used after [0] and created after [1]."""
        s = self.config.session
        return (
            now - (self.idle_timeout_s - s.safety_margin_s),
            now - (self.max_lifetime_s - s.lifetime_margin_s),
        )

    # -- borrow -----------------------------------------------------------
    def try_acquire(self, count_saturation: bool = True) -> Lease | None:
        """Non-blocking. None means nothing is free and no new session may start now
        (the pool is full, or pool.max_new_sessions_per_s says not yet), or the store
        was too busy to say (StoreBusy)."""
        got = self._attempt(count_saturation)
        return got if isinstance(got, Lease) else None

    def acquire(self, timeout: float | None = None) -> Lease:
        """Blocking. Waits up to timeout (default: pool.acquire_timeout_s) for a returned
        session, or for its turn to start a new one under the rate limit."""
        p = self.config.pool
        timeout = p.acquire_timeout_s if timeout is None else timeout
        start = time.monotonic()
        got = self._attempt(count=True)
        if isinstance(got, Lease):
            return got
        if not self._join_waiters():
            self.stats.inc("rejected")
            return self._exhausted(f"{p.max_waiters} callers are already waiting")
        try:
            got = self._wait(start + timeout)
        finally:
            self._leave_waiters()
        self.stats.waited(time.monotonic() - start)
        if isinstance(got, Lease):
            return got
        self.stats.inc("exhausted")
        if got is _Blocked.RATE:
            reason = f"no session free and no new one allowed within {timeout}s"
        elif got is _Blocked.BUSY:
            reason = f"the session store stayed too busy to answer for {timeout}s"
        else:
            reason = f"no session free within {timeout}s (capacity {p.capacity})"
        return self._exhausted(reason)

    def session(self, timeout: float | None = None) -> _Session:
        """Borrow for the length of a `with` block, or an `async with` block in a
        coroutine. A session that leaves the block with an error, a cancellation
        included, is not lent again."""
        return _Session(self, timeout)

    # -- the same from asyncio (see _aio: each call runs on a thread of its own) --
    async def acquire_async(self, timeout: float | None = None) -> Lease:
        """acquire() for a coroutine: waits without blocking the event loop. A session
        found after the coroutine was cancelled is given back."""
        return await in_thread(
            lambda: self.acquire(timeout), abandoned=self.release, expected=(PoolExhausted,)
        )

    async def release_async(
        self, lease: Lease, healthy: bool = True, cold: bool | None = None
    ) -> None:
        """release() for a coroutine. Made even if the coroutine is cancelled meanwhile,
        and on the loop itself if the process can start no more threads."""
        await in_thread(lambda: self.release(lease, healthy, cold), on_loop_if_no_thread=True)

    async def renew_async(self, lease: Lease) -> bool:
        return await in_thread(lambda: self.renew(lease), on_loop_if_no_thread=True)

    async def report_async(self, lease: Lease, cold: bool | None) -> None:
        await in_thread(lambda: self.report(lease, cold), on_loop_if_no_thread=True)

    @property
    def waiting(self) -> int:
        """Callers blocked in acquire() right now."""
        return self._waiting

    # -- return -----------------------------------------------------------
    def release(self, lease: Lease, healthy: bool = True, cold: bool | None = None) -> None:
        if cold is not None:
            self.report(lease, cold)
        if not lease.managed:
            self._stop(lease.session_id, holds_slot=False)  # don't leave it lingering
            return
        owed = (lease, self.clock(), not healthy)
        if not self._return(*owed):
            with self._returns_lock:
                self._returns_owed.append(owed)  # made again once the store answers

    def _return(self, lease: Lease, at: float, retire: bool) -> bool:
        """False if the store could not be told."""
        try:
            result = self.store.release(lease, at, retire=retire)
        except StoreUnavailable as error:
            self._store_failed(error)
            return False
        if result == "stale":
            self.stats.inc("stale_releases")
        elif result == "retired":
            self._stop(lease.session_id)  # its slot frees up once the stop is done
        else:
            self.notify()
        return True

    def _settle_returns(self) -> None:
        """Make the returns the store missed while it could not be reached. Until it
        hears of one, that session is lent to nobody, and once its lease ran out it
        would be taken for abandoned and stopped: an outage of a second would cost
        every session returned during it."""
        while True:
            with self._returns_lock:
                if not self._returns_owed:
                    return
                owed = self._returns_owed.popleft()
            if not self._return(*owed):
                with self._returns_lock:
                    self._returns_owed.appendleft(owed)
                return

    def _settle_returns_soon(self) -> None:
        with self._returns_lock:
            if self._settling_queued or not self._returns_owed:
                return
            self._settling_queued = True
        self._background.submit(self._settle_returns_in_background)

    def _settle_returns_in_background(self) -> None:
        try:
            self._settle_returns()
        finally:
            with self._returns_lock:
                self._settling_queued = False

    def renew(self, lease: Lease) -> bool:
        """Extend a lease during a long or streaming request. False once the lease is
        known to be lost; while the store can't be reached it is not known, so True."""
        if not lease.managed:
            return True
        try:
            ok = self.store.renew(lease, self.clock(), self.config.pool.lease_ttl_s)
        except StoreUnavailable as error:
            self._store_failed(error)
            return True
        if not ok:
            self.stats.inc("stale_releases")
        return ok

    def report(self, lease: Lease, cold: bool | None) -> None:
        """Feed back the agent's cold_start flag. A reused session that reports cold
        is a false-warm hand-out."""
        if cold is None or not lease.managed or not lease.reused:
            return
        if not cold:
            self.stats.inc("warm_hits")
            return
        self.stats.inc("false_warm")
        try:
            self.store.mark_recreated(lease.session_id, self.clock())
        except StoreUnavailable as error:  # its age stays as it was: lent a little less long
            self._store_failed(error)

    # -- operations -------------------------------------------------------
    def housekeep(self) -> None:
        """Take back expired leases, forget sessions the runtime has reclaimed, make the
        stops still owed and, with session.on_retire: stop, stop the sessions no longer
        lent. Borrowing runs this by itself every pool.housekeeping_interval_s; call it
        to force a pass."""
        self._settle_returns()  # first: a return owed must not be mistaken for a lost lease
        now = self.clock()
        reaped = self.store.reap(now, self.idle_timeout_s)
        for sid in reaped.expired_leases:
            # The holder vanished mid-request and may still be running: never lend
            # this microVM to someone else. Stop it instead.
            self.stats.inc("lease_expired")
            self._stop(sid)
        self.stats.inc("idle_expired", len(reaped.idle_gone))
        self.stats.inc("stops_abandoned", len(reaped.stops_abandoned))
        if reaped.stops_abandoned:
            _log.warning(
                "gave up stopping %d session(s) whose idle timeout has passed; "
                "the runtime reclaims idle sessions by itself",
                len(reaped.stops_abandoned),
            )
        if reaped.idle_gone or reaped.stops_abandoned:
            self.notify(everyone=True)  # all of that is settled before the store is asked again
        for sid in self.store.stops_due(now, STOP_RETRY_S):
            self._stop(sid)  # one that failed, or that its process never got to make
        if self.config.session.on_retire == "stop":
            idle_cut, age_cut = self.cutoffs(now)
            while (victim := self.store.pop_draining(now, idle_cut, age_cut)) is not None:
                self._stop(victim)

    def flush(self, timeout: float = 30.0) -> int:
        """Call after deploying a new runtime version: nothing currently pooled is lent
        again. Waits up to timeout for the pooled sessions to be stopped."""
        ids = self.store.flush(self.clock())
        for sid in ids:
            self._stop(sid)
        self.join(timeout)
        return len(ids)

    def join(self, timeout: float = 10.0) -> bool:
        """Wait for queued stops and housekeeping to finish, e.g. before the process
        exits. False if timeout ran out first."""
        return self._background.join(timeout)

    def on_saturated(self, callback: Callable[[PoolState], object]) -> None:
        """Called, at most once a second, when someone asks for a session and the pool is full."""
        self._saturated_cbs.append(callback)

    def state(self) -> PoolState | None:
        """How many sessions the store holds in each state. None while the store cannot
        be reached: the outage is counted in stats.store_errors and logged, as for any
        other store call, and no number is made up in its place."""
        try:
            return self.store.snapshot(*self.cutoffs(self.clock()))
        except StoreUnavailable as error:
            self._store_failed(error)
            return None

    def snapshot(self) -> dict[str, float]:
        """The counts, capacity and waiting callers; the five numbers read from the store
        (free, draining, leased, stopping, saturation) are left out while it is down."""
        st = self.state()  # first, so that a failed read is in store_errors
        capacity = self.config.pool.capacity
        known = {**self.stats.as_dict(), "capacity": capacity, "waiting": self._waiting}
        if st is None:
            return known
        return {
            **known,
            "free": st.free,
            "draining": st.draining,
            "leased": st.leased,
            "stopping": st.stopping,
            "saturation": st.leased / capacity,
        }

    def notify(self, everyone: bool = False) -> None:
        """Tell waiting acquire() calls that a session may be free: one retries per
        call, or all of them with everyone=True."""
        if self._waiting == 0:  # a caller about to wait re-checks after joining
            return
        with self._cond:
            if everyone:
                self._permits = self._waiting
                self._cond.notify_all()
            else:
                self._permits = min(self._permits + 1, self._waiting)
                self._cond.notify()

    # -- internals: borrowing ---------------------------------------------
    def _attempt(self, count: bool, grant: Grant | None = None) -> Lease | _Blocked:
        """One try. grant: a new-session grant the caller already holds (a booking come due)."""
        self._housekeep_if_due()
        now = self.clock()
        idle_cut, age_cut = self.cutoffs(now)
        p = self.config.pool
        try:
            lease = self.store.acquire(self.owner, now, p.lease_ttl_s, idle_cut, age_cut)
            if self._returns_owed:  # the store answers again
                self._settle_returns_soon()
            if lease:
                if grant:
                    self._give_back(grant)
                self.stats.inc("reused")
                return lease
            if grant is None:
                grant = self._limiter.try_take()
                if grant is None:
                    if count:
                        self.stats.inc("rate_limited")
                    return _Blocked.RATE
            lease = self._register_or_evict(now, idle_cut, age_cut)
        except StoreBusy as error:  # loaded, not cut off: wait as if the pool were full
            self._store_failed(error)
            if grant:
                self._give_back(grant)
            return _Blocked.BUSY
        except StoreUnavailable as error:
            # The pool must never become a single point of failure: degrade to "no pool".
            self._store_failed(error)
            if grant:
                self._give_back(grant)
            self.notify(everyone=True)  # those waiting fall back too, not at their next poll
            return self._unmanaged(now)
        if lease:
            self.stats.inc("created")
            return lease
        self._give_back(grant)
        if count:
            self._saturated(idle_cut, age_cut)
        return _Blocked.FULL

    def _wait(self, deadline: float) -> Lease | _Blocked:
        """Retry until deadline: on each release in this process (one waiter per
        release), when the waiters' booked new-session grant comes due (one waiter),
        and on a backoff poll for releases in other processes."""
        me = object()  # for taking turns at polling a shared store
        poll = POLL_MIN_S if self._shared_store else LOCAL_RECHECK_S
        try:
            got = self._attempt(count=False)  # once more: a release may have come first
            while not isinstance(got, Lease):
                now = time.monotonic()
                if now >= deadline:
                    break
                if got is _Blocked.RATE:
                    self._book()
                jittered = poll * random.uniform(0.5, 1.0)
                if self._shared_store:
                    grant, polled = self._park(deadline, poll_s=jittered, me=me)
                    if polled:
                        poll = min(poll * 2, POLL_MAX_S)
                else:
                    grant, _ = self._park(min(deadline, now + jittered))
                got = self._use_booking(grant) if grant else self._attempt(count=False)
            return got
        finally:
            if self._shared_store:
                with self._cond:
                    if self._poller is me:
                        self._poller = None
                        self._cond.notify()  # a parked waiter takes over the polling
                if isinstance(got, Lease) and got.managed:
                    # Found one: there may be more, returned elsewhere at the same time.
                    # The next waiter looks at once, and so on until one finds nothing.
                    self.notify()

    def _book(self) -> None:
        """Book the waiters' next new-session grant, unless they have one. One booking
        at a time spaces new sessions 1/rate apart with a single waiter waking for each,
        and an unused booking can always be handed back."""
        with self._cond:
            if self._booking is not None or self._booking_on_its_way:
                return
            self._booking_on_its_way = True
        grant: Grant | None = None
        try:
            grant = self._limiter.reserve()  # may be a store round trip: no lock held
        except StoreUnavailable as error:  # no booking: the next attempt falls back by itself
            self._store_failed(error)
        finally:
            with self._cond:
                self._booking_on_its_way = False
                if grant is not None:
                    self._booking = grant
                    self._booking_due = time.monotonic() + grant.wait
                    self._cond.notify()  # a parked waiter keeps the alarm

    def _use_booking(self, grant: Grant) -> Lease | _Blocked:
        full = False
        try:
            got = self._attempt(count=False, grant=grant)
            full = got is _Blocked.FULL
            return got
        finally:
            if not full and self._waiting > 1:
                self._book()  # others still wait for a new session: keep the line moving

    def _park(
        self, until: float, poll_s: float | None = None, me: object = None
    ) -> tuple[Grant | None, bool]:
        """Sleep until a release, until `until`, or until the booked grant is due.
        Returns the grant if it is ours to use, and whether we woke to poll. Only one
        parked waiter times its sleep to a booking (keeps its alarm), and with poll_s
        (a shared store) only one, `me` while it is our turn, wakes after poll_s to poll;
        when either leaves, another takes that over."""
        with self._cond:
            kept: Grant | None = None  # the booking whose alarm we keep
            # Not our turn to poll: look again after a while all the same, in case a
            # hand-over went missing; spread out, so that waiters don't look all at once.
            recheck_at = time.monotonic() + NOT_POLLING_RECHECK_S * random.uniform(0.5, 1.0)
            poll_at: float | None = None
            try:
                while True:
                    now = time.monotonic()
                    if self._permits:
                        self._permits -= 1
                        return None, False
                    booking = self._booking
                    if booking is not None and now >= self._booking_due:
                        self._booking = None
                        return booking, False
                    wake = until
                    if poll_s is not None:
                        if self._poller is None:
                            self._poller = me  # our turn to poll
                        if self._poller is me:
                            poll_at = now + poll_s if poll_at is None else poll_at
                            if now >= poll_at:
                                return None, True
                            wake = min(wake, poll_at)
                        else:
                            wake = min(wake, recheck_at)
                    if booking is not None and self._alarm_for is not booking:
                        self._alarm_for = kept = booking  # nobody times this one yet
                    if booking is not None and kept is booking:
                        wake = min(wake, self._booking_due)
                    if wake <= now:
                        return None, False
                    self._cond.wait(wake - now)
            finally:
                if kept is not None and self._alarm_for is kept:
                    self._alarm_for = None
                if self._booking is not None and self._alarm_for is not self._booking:
                    self._cond.notify()  # wake another parked waiter to keep the alarm

    def _join_waiters(self) -> bool:
        cap = self.config.pool.max_waiters
        with self._cond:
            if cap is not None and self._waiting >= cap:
                return False
            self._waiting += 1
            return True

    def _leave_waiters(self) -> None:
        unused: Grant | None = None
        with self._cond:
            self._waiting -= 1
            self._permits = min(self._permits, self._waiting)
            if self._waiting == 0 and self._booking is not None:
                unused, self._booking = self._booking, None  # nobody left to use it
                if not self._shared_store:
                    # The limiter is in this process: return the slot before letting
                    # go, so that whoever books next gets it rather than the one after.
                    self._give_back(unused)
                    unused = None
        if unused is not None:
            # A round trip to the store, so not under the lock. A caller who books
            # meanwhile gets the next slot and this one lapses: slower, never faster.
            self._give_back(unused)

    def _give_back(self, grant: Grant) -> None:
        """Return a grant that was not needed. Best effort: one a store can't take back
        only leaves the limit a little stricter than configured."""
        try:
            self._limiter.give_back(grant)
        except StoreUnavailable as error:
            self._store_failed(error)

    def _exhausted(self, reason: str) -> Lease:
        if self.config.pool.on_exhausted == "overflow":
            return self._unmanaged(self.clock())
        raise PoolExhausted(reason)

    def _register_or_evict(self, now: float, idle_cut: float, age_cut: float) -> Lease | None:
        lease = self._register(now)
        if lease is None:
            # Full, but maybe only with sessions we no longer lend: stop one to free its slot.
            victim = self.store.pop_draining(now, idle_cut, age_cut)
            if victim:
                self._stop(victim)
                lease = self._register(now)  # succeeds once that stop is done
        return lease

    def _register(self, now: float) -> Lease | None:
        p = self.config.pool
        return self.store.register(new_session_id(), self.owner, now, p.lease_ttl_s, p.capacity)

    def _new_session(self, now: float) -> Lease | None:
        """A brand-new pooled session if the rate limit and capacity allow (for keep-warm)."""
        grant = self._limiter.try_take()
        if grant is None:
            self.stats.inc("rate_limited")
            return None
        try:
            lease = self._register(now)
        except StoreUnavailable:
            self._give_back(grant)
            raise
        if lease is None:
            self._give_back(grant)
        return lease

    def _unmanaged(self, now: float) -> Lease:
        self.stats.inc("overflow")
        return Lease(
            new_session_id(),
            0,
            self.owner,
            now + self.config.pool.lease_ttl_s,
            reused=False,
            managed=False,
        )

    def _saturated(self, idle_cut: float, age_cut: float) -> None:
        self.stats.inc("saturated")
        if not self._saturated_cbs:
            return
        now = self._elapsed()
        with self._callback_lock:
            if 0 <= now - self._last_callback < SATURATED_CALLBACK_EVERY_S:
                return
            self._last_callback = now
        try:
            st = self.store.snapshot(idle_cut, age_cut)
        except StoreUnavailable as error:  # nothing to tell the hooks; the caller is still answered
            self._store_failed(error)
            return
        for cb in list(self._saturated_cbs):
            try:
                cb(st)
            except Exception:  # an alerting hook must not fail the request
                _log.exception("on_saturated callback failed")

    def _store_failed(self, error: StoreUnavailable) -> None:
        """Count it, and say so once in a while. Callers are still served, so nothing
        else tells an operator that the pool has stopped pooling. A busy store is counted
        and reported apart: it is load, and an alarm on store_errors means an outage."""
        busy = isinstance(error, StoreBusy)
        self.stats.inc("store_busy" if busy else "store_errors")
        now = self._elapsed()
        with self._store_warning_lock:
            self._store_errors_unreported[busy] += 1
            if 0 <= now - self._last_store_warning[busy] < STORE_WARNING_EVERY_S:
                return
            failed = self._store_errors_unreported[busy]
            self._store_errors_unreported[busy] = 0
            self._last_store_warning[busy] = now
        if busy:
            _log.warning(
                "the session store was too busy for %d call(s); latest: %s. Borrows wait "
                "as for a full pool and returns are made again later. Give the store more "
                "room (for RedisStore.from_url: max_connections, timeout_s) or let fewer "
                "callers wait at once (pool.max_waiters)",
                failed,
                error,
            )
            return
        _log.warning(
            "the session store failed %d call(s); latest error: %s. Meanwhile callers "
            "are given new sessions, each a cold start, and returned ones are not reused",
            failed,
            error,
        )

    def _report_failed_stop(self, error: Exception) -> None:
        """One warning per retry period, however many stops fail. An outage must not
        flood the log, but a stop that never works (a missing permission, say) leaves
        sessions holding their places: the log has to say why."""
        now = self._elapsed()
        with self._stops_lock:
            self._stop_errors_unreported += 1
            if 0 <= now - self._last_stop_warning < STOP_RETRY_S:
                return
            failed, self._stop_errors_unreported = self._stop_errors_unreported, 0
            self._last_stop_warning = now
        _log.warning(
            "could not stop %d session(s); latest error: %r. A pooled session keeps its "
            "place and the stop is tried again every %.0f s until its idle timeout",
            failed,
            error,
            STOP_RETRY_S,
        )

    # -- internals: background work ---------------------------------------
    def _housekeep_if_due(self) -> None:
        now = self._elapsed()
        interval = self.config.pool.housekeeping_interval_s
        if 0 <= now - self._last_housekeeping < interval:  # < 0: the clock stepped back
            return
        with self._housekeeping_lock:
            if self._housekeeping_queued or 0 <= now - self._last_housekeeping < interval:
                return
            self._housekeeping_queued = True
            self._last_housekeeping = now
        self._background.submit(self._housekeep_quietly)

    def _housekeep_quietly(self) -> None:
        try:
            self.housekeep()
        except StoreUnavailable as error:  # an outage: said once in a while, not at every pass
            self.stats.inc("housekeeping_errors")
            self._store_failed(error)
        except Exception:
            self.stats.inc("housekeeping_errors")
            _log.exception("session pool housekeeping failed")
        finally:
            with self._housekeeping_lock:
                self._housekeeping_queued = False

    def _stop(self, session_id: str, holds_slot: bool = True) -> None:
        """holds_slot: a pooled session, which the store keeps, counted against capacity,
        until its stop is confirmed. Overflow and fallback sessions never counted."""
        with self._stops_lock:
            if session_id in self._stops_under_way:
                return  # the store offered it again while our own stop is still queued
            self._stops_under_way.add(session_id)
        self._background.submit(functools.partial(self._stop_now, session_id, holds_slot))

    def _stop_now(self, session_id: str, holds_slot: bool) -> None:
        try:
            self.runtime.stop(session_id)
        except Exception as error:
            # A pooled session keeps its slot, since it is still alive: housekeeping
            # tries again, and the idle timeout is the backstop.
            self.stats.inc("stop_errors")
            self._report_failed_stop(error)
            return
        finally:
            with self._stops_lock:
                self._stops_under_way.discard(session_id)
        self.stats.inc("stopped")
        if not holds_slot:
            return
        try:
            self.store.stopped(session_id)
        except StoreUnavailable as error:  # the store still waits for it: the retry reports again
            self._store_failed(error)
            return
        self.notify()  # its slot is free now
