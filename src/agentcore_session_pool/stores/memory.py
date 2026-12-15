"""In-memory store. Correct for one process (threads share a lock); nothing more."""

from __future__ import annotations

import threading

from .base import FREE, LEASED, Lease, PoolState, ReapResult, ReleaseResult, SessionRecord


class MemoryStore:
    def __init__(self) -> None:
        self._records: dict[str, SessionRecord] = {}
        self._lock = threading.Lock()
        self._token = 0

    # -- helpers (call with the lock held) -----------------------------
    @staticmethod
    def _lendable(r: SessionRecord, idle_cutoff: float, age_cutoff: float) -> bool:
        return r.state == FREE and r.last_used_at > idle_cutoff and r.created_at > age_cutoff

    def _lease(self, r: SessionRecord, owner: str, now: float, ttl: float, reused: bool) -> Lease:
        self._token += 1
        r.state, r.owner, r.token = LEASED, owner, self._token
        r.lease_expires_at = now + ttl
        r.uses += 1
        return Lease(r.session_id, r.token, owner, r.lease_expires_at, reused)

    def _holds(self, lease: Lease) -> SessionRecord | None:
        r = self._records.get(lease.session_id)
        if r is None or r.state != LEASED or r.token != lease.token:
            return None
        return r

    # -- contract -------------------------------------------------------
    def acquire(
        self, owner: str, now: float, lease_ttl_s: float, idle_cutoff: float, age_cutoff: float
    ) -> Lease | None:
        with self._lock:
            best: SessionRecord | None = None
            for r in self._records.values():
                if self._lendable(r, idle_cutoff, age_cutoff) and (
                    best is None or r.last_used_at > best.last_used_at
                ):
                    best = r
            if best is None:
                return None
            return self._lease(best, owner, now, lease_ttl_s, reused=True)

    def register(
        self, session_id: str, owner: str, now: float, lease_ttl_s: float, capacity: int
    ) -> Lease | None:
        with self._lock:
            if len(self._records) >= capacity or session_id in self._records:
                return None
            r = SessionRecord(session_id, created_at=now, last_used_at=now)
            self._records[session_id] = r
            return self._lease(r, owner, now, lease_ttl_s, reused=False)

    def renew(self, lease: Lease, now: float, lease_ttl_s: float) -> bool:
        with self._lock:
            r = self._holds(lease)
            if r is None:
                return False
            r.lease_expires_at = now + lease_ttl_s
            return True

    def release(self, lease: Lease, now: float, retire: bool = False) -> ReleaseResult:
        with self._lock:
            r = self._holds(lease)
            if r is None:
                return "stale"
            if retire or r.doomed:
                del self._records[r.session_id]
                return "retired"
            r.state, r.owner, r.last_used_at = FREE, None, now
            return "freed"

    def retire(self, session_id: str) -> bool:
        with self._lock:
            return self._records.pop(session_id, None) is not None

    def pop_draining(self, idle_cutoff: float, age_cutoff: float) -> str | None:
        with self._lock:
            for r in self._records.values():
                if r.state == FREE and not self._lendable(r, idle_cutoff, age_cutoff):
                    del self._records[r.session_id]
                    return r.session_id
            return None

    def lease_due(
        self,
        owner: str,
        now: float,
        lease_ttl_s: float,
        idle_cutoff: float,
        age_cutoff: float,
        due_cutoff: float,
        keep: int,
    ) -> list[Lease]:
        with self._lock:
            lendable = sorted(
                (r for r in self._records.values() if self._lendable(r, idle_cutoff, age_cutoff)),
                key=lambda r: r.last_used_at,
                reverse=True,
            )[:keep]
            return [
                self._lease(r, owner, now, lease_ttl_s, reused=True)
                for r in lendable
                if r.last_used_at <= due_cutoff
            ]

    def reap(self, now: float, idle_timeout_s: float) -> ReapResult:
        out = ReapResult()
        with self._lock:
            for r in list(self._records.values()):
                if r.state == LEASED and r.lease_expires_at <= now:
                    out.expired_leases.append(r.session_id)
                    del self._records[r.session_id]
                elif r.state == FREE and r.last_used_at + idle_timeout_s <= now:
                    out.idle_gone.append(r.session_id)
                    del self._records[r.session_id]
        return out

    def mark_recreated(self, session_id: str, now: float) -> None:
        with self._lock:
            r = self._records.get(session_id)
            if r is not None:
                r.created_at = now

    def flush(self) -> list[str]:
        with self._lock:
            free = [r.session_id for r in self._records.values() if r.state == FREE]
            for sid in free:
                del self._records[sid]
            for r in self._records.values():
                r.doomed = True
            return free

    def snapshot(self, idle_cutoff: float, age_cutoff: float) -> PoolState:
        with self._lock:
            free = draining = leased = 0
            for r in self._records.values():
                if r.state == LEASED:
                    leased += 1
                elif self._lendable(r, idle_cutoff, age_cutoff):
                    free += 1
                else:
                    draining += 1
            return PoolState(free, draining, leased)
