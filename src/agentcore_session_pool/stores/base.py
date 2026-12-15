"""Store contract: every method is one atomic step.

A store owns the truth about which session is lent to whom. The pool never
reads-then-writes across two calls, so a Redis or DynamoDB implementation only
has to make each method atomic (Lua script / conditional update). A method that
covers several sessions (reap, flush, stops_due, lease_due) may take them one at
a time, as long as each session's own change is atomic.

A session is FREE or LEASED until it leaves lending, by any of release(retire=True),
retire, pop_draining, flush or an expired lease. From then on it is STOPPING: never
lent again, yet still alive at the runtime, so it keeps its slot until stopped()
reports it gone. Every process sharing the store therefore counts the same sessions,
and a stop its process never finished comes up again in stops_due for another to make.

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
STOPPING = "STOPPING"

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
    last_used_at: float  # the runtime's idle timer restarts here, as far as we know
    state: str = FREE
    owner: str | None = None
    token: int = 0
    lease_expires_at: float = 0.0
    uses: int = 0
    doomed: bool = False  # flushed while lent out: retire on release
    stop_tried_at: float = 0.0  # when someone last set out to stop it


@dataclass(frozen=True)
class PoolState:
    free: int  # lendable right now
    draining: int  # FREE but too idle / too old to lend; still alive at the runtime
    leased: int
    stopping: int = 0  # no longer lent, but not yet confirmed gone at the runtime

    @property
    def total(self) -> int:
        """Sessions alive at the runtime, as far as the store knows: what capacity limits."""
        return self.free + self.draining + self.leased + self.stopping


@dataclass
class ReapResult:
    expired_leases: list[str] = field(default_factory=list)  # now STOPPING: stop them
    idle_gone: list[str] = field(default_factory=list)  # runtime has reclaimed these
    stops_abandoned: list[str] = field(default_factory=list)  # never confirmed stopped


class SessionStore(Protocol):
    def acquire(
        self, owner: str, now: float, lease_ttl_s: float, idle_cutoff: float, age_cutoff: float
    ) -> Lease | None:
        """FREE -> LEASED for the most recently used lendable session (LIFO)."""

    def register(
        self, session_id: str, owner: str, now: float, lease_ttl_s: float, capacity: int
    ) -> Lease | None:
        """Add a brand-new session as LEASED, only while fewer than capacity sessions
        are tracked, counting the ones being stopped."""

    def renew(self, lease: Lease, now: float, lease_ttl_s: float) -> bool: ...

    def release(self, lease: Lease, now: float, retire: bool = False) -> ReleaseResult:
        """Returns 'freed', 'retired' (now STOPPING; the caller should stop it) or 'stale'."""

    def retire(self, session_id: str, now: float) -> bool:
        """FREE or LEASED -> STOPPING, whoever holds it. False if there was nothing to retire."""

    def pop_draining(self, now: float, idle_cutoff: float, age_cutoff: float) -> str | None:
        """FREE -> STOPPING for one session no longer lendable, for the caller to stop.

        Whenever a LEASED session becomes STOPPING, by this or any other method, it
        counts as last used at that moment; a FREE one keeps the time of its last use."""

    def stopped(self, session_id: str) -> None:
        """The runtime no longer has this STOPPING session: forget it, freeing its slot."""

    def stops_due(self, now: float, retry_after_s: float) -> list[str]:
        """STOPPING sessions nobody has tried to stop for retry_after_s. The caller
        tries now, which this records, so two callers don't both pick them up."""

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
        """Expired leases -> STOPPING. Forget every FREE or STOPPING session last used
        idle_timeout_s ago: the runtime reclaims an idle session by then. For a STOPPING
        one this gives up on its stop, leaving it to the runtime's own timeouts in the
        rare case that it was still being used."""

    def mark_recreated(self, session_id: str, now: float) -> None:
        """The session's holder found it on a new microVM: restart its age."""

    def flush(self, now: float) -> list[str]:
        """Every FREE session -> STOPPING (returned, to be stopped); doom leased ones."""

    def snapshot(self, idle_cutoff: float, age_cutoff: float) -> PoolState: ...
