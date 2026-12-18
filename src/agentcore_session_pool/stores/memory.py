"""In-memory store. Correct for one process (threads share a lock); nothing more.

Free sessions sit on a stack in the order they were returned, so a borrow takes
the top one in O(1) instead of scanning. Entries are never removed from the
middle: an entry whose session has since been lent, stopped or reaped is
stale, and is skipped when it surfaces. Each reap compacts the stack.
"""

from __future__ import annotations

import math
import threading
from collections import deque
from dataclasses import dataclass

from .._fork import reset_in_forked_child
from ..limits import Grant, Schedule
from .base import Lease, PoolState, ReapResult, ReleaseResult

FREE = "FREE"
LEASED = "LEASED"
STOPPING = "STOPPING"


@dataclass
class SessionRecord:
    """What a MemoryStore knows of one session."""

    session_id: str
    created_at: float  # when the current microVM was (re)created, as far as we know
    last_used_at: float  # the runtime's idle timer restarts here, as far as we know
    state: str = FREE
    owner: str | None = None
    token: int = 0
    lease_expires_at: float = 0.0
    doomed: bool = False  # flushed while lent out: retire on release
    stop_tried_at: float = 0.0  # when someone last set out to stop it


_Entry = tuple[int, str]  # (token of the lease that ended, session id)


class MemoryStore:
    shared = False  # only this process uses it, so every release reaches the pool's notify()

    def __init__(self) -> None:
        self._token = 0
        self._reset_after_fork()
        reset_in_forked_child(self)

    def _reset_after_fork(self) -> None:
        """Also the initial state. A forked child starts empty: the sessions in the
        parent's copy are the parent's to lend."""
        self._records: dict[str, SessionRecord] = {}
        self._free: deque[_Entry] = deque()  # right end = most recently returned
        self._aged: dict[str, int] = {}  # free but past their max lifetime: never lent again
        self._new_sessions = Schedule()
        self._leader: str | None = None
        self._lead_ends = -math.inf
        self._lock = threading.Lock()

    # -- helpers (call with the lock held) -----------------------------
    @staticmethod
    def _lendable(r: SessionRecord, idle_cutoff: float, age_cutoff: float) -> bool:
        return r.state == FREE and r.last_used_at > idle_cutoff and r.created_at > age_cutoff

    def _lease(self, r: SessionRecord, owner: str, now: float, ttl: float, reused: bool) -> Lease:
        self._token += 1
        r.state, r.owner, r.token = LEASED, owner, self._token
        r.lease_expires_at = now + ttl
        return Lease(r.session_id, r.token, owner, r.lease_expires_at, reused)

    def _holds(self, lease: Lease) -> SessionRecord | None:
        r = self._records.get(lease.session_id)
        if r is None or r.state != LEASED or r.token != lease.token:
            return None
        return r

    def _live(self, token: int, session_id: str) -> SessionRecord | None:
        """The record an entry points at, if it is still in that same free period."""
        r = self._records.get(session_id)
        if r is None or r.state != FREE or r.token != token:
            return None
        return r

    @staticmethod
    def _stop_wanted(r: SessionRecord, now: float) -> None:
        """Out of lending for good. The record stays, holding its slot, until stopped()."""
        if r.state == LEASED:
            r.last_used_at = now  # in use until now, as far as we know
        r.state, r.owner = STOPPING, None
        r.stop_tried_at = now  # whoever asked makes the first try

    def _compact(self) -> None:
        self._free = deque(e for e in self._free if self._live(*e) is not None)
        self._aged = {sid: t for sid, t in self._aged.items() if self._live(t, sid) is not None}

    # -- contract -------------------------------------------------------
    def acquire(
        self, owner: str, now: float, lease_ttl_s: float, idle_cutoff: float, age_cutoff: float
    ) -> Lease | None:
        with self._lock:
            while self._free:
                token, sid = self._free[-1]
                r = self._live(token, sid)
                if r is None:
                    self._free.pop()
                    continue
                if r.last_used_at <= idle_cutoff:
                    return None  # the newest is too idle, so is everything under it
                self._free.pop()
                if r.created_at <= age_cutoff:
                    self._aged[sid] = token  # too old to lend; pop_draining takes it from here
                    continue
                return self._lease(r, owner, now, lease_ttl_s, reused=True)
            return None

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
                self._stop_wanted(r, now)
                return "retired"
            r.state, r.owner, r.last_used_at = FREE, None, now
            self._free.append((r.token, r.session_id))
            return "freed"

    def pop_draining(self, now: float, idle_cutoff: float, age_cutoff: float) -> str | None:
        """O(1): takes sessions found too old by acquire, then too-idle ones from the
        bottom of the stack. A too-old session still buried under lendable ones is
        found once borrowing reaches it, or leaves by idling out."""
        with self._lock:
            while self._aged:
                sid, token = self._aged.popitem()
                r = self._live(token, sid)
                if r is not None:
                    self._stop_wanted(r, now)
                    return sid
            while self._free:  # the left end is the least recently used
                token, sid = self._free[0]
                r = self._live(token, sid)
                if r is not None and self._lendable(r, idle_cutoff, age_cutoff):
                    return None
                self._free.popleft()
                if r is not None:
                    self._stop_wanted(r, now)
                    return sid
            return None

    def stopped(self, session_id: str) -> None:
        with self._lock:
            r = self._records.get(session_id)
            if r is not None and r.state == STOPPING:
                del self._records[session_id]

    def stops_due(self, now: float, retry_after_s: float) -> list[str]:
        with self._lock:
            due = [
                r
                for r in self._records.values()
                if r.state == STOPPING and r.stop_tried_at + retry_after_s <= now
            ]
            for r in due:
                r.stop_tried_at = now
            return [r.session_id for r in due]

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
            newest: list[SessionRecord] = []
            for token, sid in reversed(self._free):
                if len(newest) >= keep:
                    break
                r = self._live(token, sid)
                if r is not None and self._lendable(r, idle_cutoff, age_cutoff):
                    newest.append(r)
            # Leasing makes their stack entries stale; release pushes fresh ones.
            return [
                self._lease(r, owner, now, lease_ttl_s, reused=True)
                for r in newest
                if r.last_used_at <= due_cutoff
            ]

    def reap(self, now: float, idle_timeout_s: float) -> ReapResult:
        out = ReapResult()
        with self._lock:
            for r in list(self._records.values()):
                if r.state == LEASED:
                    if r.lease_expires_at <= now:
                        out.expired_leases.append(r.session_id)
                        self._stop_wanted(r, now)
                elif r.last_used_at + idle_timeout_s <= now:  # idled out at the runtime
                    gone = out.idle_gone if r.state == FREE else out.stops_abandoned
                    gone.append(r.session_id)
                    del self._records[r.session_id]
            self._compact()
        return out

    def mark_recreated(self, session_id: str, now: float) -> None:
        with self._lock:
            r = self._records.get(session_id)
            if r is not None:
                r.created_at = now

    def flush(self, now: float) -> list[str]:
        with self._lock:
            free = [r for r in self._records.values() if r.state == FREE]
            for r in free:
                self._stop_wanted(r, now)
            for r in self._records.values():
                r.doomed = r.state == LEASED
            self._free.clear()
            self._aged.clear()
            return [r.session_id for r in free]

    def take_grant(self, now: float, interval_s: float, tolerance_s: float) -> Grant | None:
        with self._lock:
            return self._new_sessions.take(now, interval_s, tolerance_s)

    def book_grant(self, now: float, interval_s: float, tolerance_s: float) -> Grant:
        with self._lock:
            return self._new_sessions.book(now, interval_s, tolerance_s)

    def return_grant(self, grant: Grant) -> None:
        with self._lock:
            self._new_sessions.give_back(grant)

    def lead(self, holder: str, now: float, ttl_s: float) -> bool:
        with self._lock:
            if self._leader not in (None, holder) and now < self._lead_ends:
                return False
            self._leader, self._lead_ends = holder, now + ttl_s
            return True

    def resign(self, holder: str) -> None:
        with self._lock:
            if self._leader == holder:
                self._leader, self._lead_ends = None, -math.inf

    def state(self, idle_cutoff: float, age_cutoff: float) -> PoolState:
        with self._lock:
            free = draining = leased = stopping = 0
            for sid, r in self._records.items():
                if r.state == LEASED:
                    leased += 1
                elif r.state == STOPPING:
                    stopping += 1
                elif self._lendable(r, idle_cutoff, age_cutoff) and self._aged.get(sid) != r.token:
                    free += 1  # one a borrow found too old is no longer lent, whatever its age now
                else:
                    draining += 1
            return PoolState(free, draining, leased, stopping)
