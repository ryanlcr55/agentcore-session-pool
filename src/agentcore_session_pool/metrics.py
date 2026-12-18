"""The pool's counters: pool.stats, and pool.metrics() with the store's counts."""

from __future__ import annotations

import threading
from dataclasses import dataclass, field, fields


@dataclass
class Stats:
    """Totals since the process started (or was forked). Every int and float field is
    also a metric name: see telemetry."""

    reused: int = 0  # borrowed an existing session
    created: int = 0  # no free session: started a new one (cold by design)
    warm_hits: int = 0  # reused and reported warm
    false_warm: int = 0  # reused but reported cold: the defect this project exists to avoid
    saturated: int = 0  # acquire attempts that found the pool full
    rate_limited: int = 0  # attempts that needed a new session but had to wait for their turn
    rejected: int = 0  # acquires refused at once because pool.max_waiters were already waiting
    waits: int = 0  # blocking acquires that had to wait
    wait_s_total: float = 0.0
    wait_s_max: float = 0.0
    exhausted: int = 0  # waited the full timeout and still got nothing
    overflow: int = 0  # unmanaged sessions handed out (overflow or store fallback)
    stale_leases: int = 0  # release / renew by a holder whose lease was already taken back
    leases_expired: int = 0  # holders that kept a session past its lease: it is stopped
    idle_expired: int = 0  # sessions that left the pool by idling out (natural scale-down)
    keepalive_pings: int = 0
    ping_errors: int = 0  # keeper pings that failed: those sessions are stopped, not lent
    prewarmed: int = 0  # sessions the keeper started to honour min_free (this costs money)
    stopped: int = 0
    stop_errors: int = 0  # failed attempts; a pooled session is tried again
    stops_abandoned: int = 0  # never confirmed stopped; left to the runtime's idle timeout
    store_errors: int = 0  # store calls that failed: down, refused, broken
    store_busy: int = 0  # store calls it was too busy to take (StoreBusy): load, not an outage
    housekeeping_errors: int = 0  # housekeeping / keeper passes that raised; they keep running
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False, compare=False)

    def _reset_after_fork(self) -> None:
        """A forked child counts from zero: what happened before is the parent's to report."""
        fresh = Stats()
        for f in fields(self):
            setattr(self, f.name, getattr(fresh, f.name))

    def inc(self, name: str, n: float = 1) -> None:
        with self._lock:
            setattr(self, name, getattr(self, name) + n)

    def waited(self, seconds: float) -> None:
        with self._lock:
            self.waits += 1
            self.wait_s_total += seconds
            self.wait_s_max = max(self.wait_s_max, seconds)

    @property
    def reuse_rate(self) -> float:
        total = self.reused + self.created
        return self.reused / total if total else 0.0

    @property
    def false_warm_rate(self) -> float:
        judged = self.warm_hits + self.false_warm
        return self.false_warm / judged if judged else 0.0

    def as_dict(self) -> dict[str, float]:
        with self._lock:
            d: dict[str, float] = {
                f.name: getattr(self, f.name) for f in fields(self) if not f.name.startswith("_")
            }
        d["reuse_rate"] = self.reuse_rate
        d["false_warm_rate"] = self.false_warm_rate
        return d
