"""Store contract: every method is one atomic step.

A store owns the truth about which session is lent to whom. The pool never
reads-then-writes across two calls, so a Redis or DynamoDB implementation only
has to make each method atomic (Lua script / conditional update). A method that
covers several sessions (reap, flush, stops_due, lease_due) may take them one at
a time, as long as each session's own change is atomic.

A session is FREE or LEASED until it leaves lending, by any of release(retire=True),
pop_draining, flush or an expired lease. From then on it is STOPPING: never
lent again, yet still alive at the runtime, so it keeps its slot until stopped()
reports it gone. Every process sharing the store therefore counts the same sessions,
and a stop its process never finished comes up again in stops_due for another to make.

Optional attribute `shared` (default True): whether other processes use the
same store. Waiting callers then poll it, since a release may happen elsewhere,
and the rate of new sessions is kept on the store's schedule (take_grant and its
companions), so that all of them stay under one rate together. A store only this
process uses sets it to False: waiters just wait to be notified, and the pool
keeps the rate by itself.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Literal, Protocol

from ..limits import Grant

FREE = "FREE"
LEASED = "LEASED"
STOPPING = "STOPPING"

ReleaseResult = Literal["freed", "retired", "stale"]


class StoreUnavailable(Exception):
    """The backing store can't be reached. The pool falls back to a fresh session."""


class StoreBusy(StoreUnavailable):
    """The store is up but could not take this call in time: all connections in use,
    throttled. The pool is loaded, not cut off, so a borrow keeps waiting under the
    pool's own rules instead of falling back to a fresh session. Elsewhere it is
    handled as StoreUnavailable."""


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
        are tracked, counting the ones being stopped. None for a session already
        tracked; a store reached over a network may instead answer the very same call,
        sent again because its reply was lost, with the lease that call made."""

    def renew(self, lease: Lease, now: float, lease_ttl_s: float) -> bool: ...

    def release(self, lease: Lease, now: float, retire: bool = False) -> ReleaseResult:
        """Returns 'freed', 'retired' (now STOPPING; the caller should stop it) or 'stale'."""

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

    # The schedule of new sessions: one slot every interval_s, shared by every caller.
    # limits.Schedule has the rules. Each grant carries a number of its own (seq), so
    # that return_grant is safe to send twice.
    #
    # The schedule needs one clock. Callers on different machines hand in clocks that
    # differ; a difference of d seconds lets d / interval_s extra sessions through. So
    # a store that has a clock of its own (Redis: TIME) must go by it and ignore `now`.
    def take_grant(self, now: float, interval_s: float, tolerance_s: float) -> Grant | None:
        """Take the next slot if it may be used now, up to tolerance_s ahead of its
        time; otherwise None, and nothing changes."""

    def book_grant(self, now: float, interval_s: float, tolerance_s: float) -> Grant:
        """Take the next slot whenever it is: the grant's wait says how long from now."""

    def return_grant(self, grant: Grant) -> None:
        """Hand an unused grant's slot back, if nothing has changed the schedule since
        it was made. Otherwise it lapses: giving its slot out again would let two
        callers share it. Sending the same return again changes nothing."""

    def snapshot(self, idle_cutoff: float, age_cutoff: float) -> PoolState: ...

    # The keepers' lead: every process may run a Keeper, and the one that leads does
    # the keeping. Like the schedule, a store with a clock of its own times it by that.
    def lead(self, holder: str, now: float, ttl_s: float) -> bool:
        """Take the lead, or keep it, for ttl_s from now. False, and nothing changes,
        while another holder's lead has not run out."""

    def resign(self, holder: str) -> None:
        """Give the lead up, if holder has it, so another can take it at once."""
