"""SessionPool: lend AgentCore Runtime sessions like pooled connections.

Only for stateless agents: successive borrowers share one microVM.
"""

from __future__ import annotations

import threading
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager

from .config import Config
from .metrics import Stats
from .runtime import RuntimeClient
from .stores import Lease, MemoryStore, PoolState, SessionStore, StoreUnavailable


class PoolExhausted(Exception):
    """Every session is lent out and none came back within acquire_timeout_s."""


def new_session_id() -> str:
    return f"pool-{uuid.uuid4().hex}"  # AgentCore needs >= 33 characters; this is 37


class Borrowed:
    """What `with pool.session() as s` yields."""

    def __init__(self, pool: SessionPool, lease: Lease) -> None:
        self._pool, self.lease = pool, lease
        self.id = lease.session_id
        self.healthy = True

    def report(self, cold: bool | None) -> None:
        self._pool.report(self.lease, cold)

    def renew(self) -> bool:
        return self._pool.renew(self.lease)


class SessionPool:
    def __init__(
        self,
        config: Config,
        runtime: RuntimeClient,
        store: SessionStore | None = None,
        clock: Callable[[], float] = time.time,
        owner: str | None = None,
    ) -> None:
        self.config = config.validate()
        self.runtime = runtime
        self.store: SessionStore = store if store is not None else MemoryStore()
        self.clock = clock
        self.owner = owner or f"pool-{uuid.uuid4().hex[:8]}"
        self.stats = Stats()
        self._cond = threading.Condition()
        self._saturated_cbs: list[Callable[[PoolState], object]] = []

        s = config.session
        if s.idle_timeout_s is None or s.max_lifetime_s is None:
            idle, life = runtime.get_lifecycle()  # "auto": never drift from the runtime's settings
        else:
            idle, life = s.idle_timeout_s, s.max_lifetime_s
        self.idle_timeout_s = s.idle_timeout_s or idle
        self.max_lifetime_s = s.max_lifetime_s or life
        config.validate_lifecycle(self.idle_timeout_s, self.max_lifetime_s)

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
        """Non-blocking. None means the pool is at capacity with nothing free."""
        now = self.clock()
        idle_cut, age_cut = self.cutoffs(now)
        p = self.config.pool
        try:
            lease = self.store.acquire(self.owner, now, p.lease_ttl_s, idle_cut, age_cut)
            if lease:
                self.stats.inc("reused")
                return lease
            lease = self._register(now)
            if lease is None:
                # Full, but maybe only with sessions we no longer lend: stop one to free its slot.
                victim = self.store.pop_draining(idle_cut, age_cut)
                if victim:
                    self._stop(victim)
                    lease = self._register(now)
            if lease:
                self.stats.inc("created")
                return lease
        except StoreUnavailable:
            # The pool must never become a single point of failure: degrade to "no pool".
            self.stats.inc("store_errors")
            return self._unmanaged(now)
        if count_saturation:
            self._saturated(idle_cut, age_cut)
        return None

    def acquire(self, timeout: float | None = None) -> Lease:
        """Blocking. Waits up to timeout (default: pool.acquire_timeout_s) for a release."""
        p = self.config.pool
        timeout = p.acquire_timeout_s if timeout is None else timeout
        start = time.monotonic()
        first = True
        with self._cond:
            while True:
                lease = self.try_acquire(count_saturation=first)
                if lease:
                    if not first:
                        self.stats.waited(time.monotonic() - start)
                    return lease
                first = False
                remaining = timeout - (time.monotonic() - start)
                if remaining <= 0:
                    break
                # Also poll: with a shared store, another process may be the one releasing.
                self._cond.wait(min(remaining, 0.05))
        self.stats.waited(time.monotonic() - start)
        self.stats.inc("exhausted")
        if p.on_exhausted == "overflow":
            return self._unmanaged(self.clock())
        raise PoolExhausted(f"no session free within {timeout}s (capacity {p.capacity})")

    @contextmanager
    def session(self, timeout: float | None = None) -> Iterator[Borrowed]:
        b = Borrowed(self, self.acquire(timeout))
        try:
            yield b
        except BaseException:
            b.healthy = False  # unknown state after an error: don't lend it again
            raise
        finally:
            self.release(b.lease, healthy=b.healthy)

    # -- return -----------------------------------------------------------
    def release(self, lease: Lease, healthy: bool = True, cold: bool | None = None) -> None:
        if cold is not None:
            self.report(lease, cold)
        if not lease.managed:
            self._stop(lease.session_id)  # don't leave an untracked session lingering
            return
        try:
            result = self.store.release(lease, self.clock(), retire=not healthy)
        except StoreUnavailable:
            self.stats.inc("store_errors")
            return
        if result == "stale":
            self.stats.inc("stale_releases")
        elif result == "retired":
            self._stop(lease.session_id)
        self.notify()

    def renew(self, lease: Lease) -> bool:
        """Extend a lease during a long or streaming request."""
        if not lease.managed:
            return True
        ok = self.store.renew(lease, self.clock(), self.config.pool.lease_ttl_s)
        if not ok:
            self.stats.inc("stale_releases")
        return ok

    def report(self, lease: Lease, cold: bool | None) -> None:
        """Feed back the agent's cold_start flag. A reused session that reports cold
        is a false-warm hand-out."""
        if cold is None or not lease.managed or not lease.reused:
            return
        if cold:
            self.stats.inc("false_warm")
            self.store.mark_recreated(lease.session_id, self.clock())
        else:
            self.stats.inc("warm_hits")

    # -- operations -------------------------------------------------------
    def flush(self) -> int:
        """Call after deploying a new runtime version: nothing currently pooled is lent again."""
        ids = self.store.flush()
        for sid in ids:
            self._stop(sid)
        return len(ids)

    def on_saturated(self, callback: Callable[[PoolState], object]) -> None:
        """Called when someone asks for a session and the pool is full."""
        self._saturated_cbs.append(callback)

    def state(self) -> PoolState:
        return self.store.snapshot(*self.cutoffs(self.clock()))

    def snapshot(self) -> dict[str, float]:
        st = self.state()
        return {
            **self.stats.as_dict(),
            "free": st.free,
            "draining": st.draining,
            "leased": st.leased,
            "capacity": self.config.pool.capacity,
            "saturation": st.leased / self.config.pool.capacity,
        }

    def notify(self) -> None:
        with self._cond:
            self._cond.notify()

    # -- internals --------------------------------------------------------
    def _register(self, now: float) -> Lease | None:
        p = self.config.pool
        return self.store.register(new_session_id(), self.owner, now, p.lease_ttl_s, p.capacity)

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
        if self._saturated_cbs:
            st = self.store.snapshot(idle_cut, age_cut)
            for cb in self._saturated_cbs:
                cb(st)

    def _stop(self, session_id: str) -> None:
        try:
            self.runtime.stop(session_id)
            self.stats.inc("stopped")
        except Exception:  # stopping is best effort; the idle timeout is the backstop
            self.stats.inc("stop_errors")
