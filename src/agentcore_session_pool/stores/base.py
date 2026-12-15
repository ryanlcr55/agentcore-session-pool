"""Store contract: every method is one atomic step.

A store owns the truth about which session is lent to whom. The pool never
reads-then-writes across two calls, so a Redis or DynamoDB implementation only
has to make each method atomic (Lua script / conditional update).

Optional attribute `shared` (default True): whether other processes use the
same store. Waiting callers then poll it, since a release may happen elsewhere.
A store only this process uses sets it to False and waiters just wait to be
notified.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Literal, Protocol

FREE = "FREE"
LEASED = "LEASED"

ReleaseResult = Literal["freed", "retired", "stale"]


class StoreUnavailable(Exception):
    """The backing store can't be reached. The pool falls back to a fresh session."""


@dataclass(frozen=True)
class Lease:
    session_id: str
    token: int  # fencing token: a stale holder can't release someone else's lease
    owner: str
    expires_at: float
    reused: bool  # True = an existing session was borrowed, so it should be warm
    managed: bool = True  # False = overflow / fallback session the store doesn't track


@dataclass
class SessionRecord:
    session_id: str
    created_at: float  # when the current microVM was (re)created, as far as we know
    last_used_at: float  # the runtime's idle timer restarts here
    state: str = FREE
    owner: str | None = None
    token: int = 0
    lease_expires_at: float = 0.0
    uses: int = 0
    doomed: bool = False  # flushed while lent out: retire on release


@dataclass(frozen=True)
class PoolState:
    free: int  # lendable right now
    draining: int  # FREE but too idle / too old to lend; still alive at the runtime
    leased: int

    @property
    def total(self) -> int:
        return self.free + self.draining + self.leased


@dataclass
class ReapResult:
    expired_leases: list[str] = field(default_factory=list)  # holder never came back
    idle_gone: list[str] = field(default_factory=list)  # runtime has reclaimed these


class SessionStore(Protocol):
    def acquire(
        self, owner: str, now: float, lease_ttl_s: float, idle_cutoff: float, age_cutoff: float
    ) -> Lease | None:
        """FREE -> LEASED for the most recently used lendable session (LIFO)."""

    def register(
        self, session_id: str, owner: str, now: float, lease_ttl_s: float, capacity: int
    ) -> Lease | None:
        """Add a brand-new session as LEASED, only while total < capacity."""

    def renew(self, lease: Lease, now: float, lease_ttl_s: float) -> bool: ...

    def release(self, lease: Lease, now: float, retire: bool = False) -> ReleaseResult:
        """Returns 'freed', 'retired' (removed; caller should stop it) or 'stale'."""

    def retire(self, session_id: str) -> bool: ...

    def pop_draining(self, idle_cutoff: float, age_cutoff: float) -> str | None:
        """Remove one FREE-but-not-lendable session so its slot can be reused."""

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
        """Among the `keep` most recently used lendable sessions, lease the ones
        whose last use is at or before due_cutoff (they need a keep-alive ping)."""

    def reap(self, now: float, idle_timeout_s: float) -> ReapResult:
        """Drop expired leases and sessions the runtime has already reclaimed."""

    def mark_recreated(self, session_id: str, now: float) -> None:
        """The session's holder found it on a new microVM: restart its age."""

    def flush(self) -> list[str]:
        """Remove every FREE session (returned, to be stopped); doom leased ones."""

    def snapshot(self, idle_cutoff: float, age_cutoff: float) -> PoolState: ...
