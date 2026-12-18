"""Rate limit for starting new sessions.

AgentCore allows 25 new sessions per second per account, shared by every
endpoint and every process. Going over it gets requests throttled, so the
pool keeps itself under a configured rate and waits for a returned session
(or its turn for a new one) instead.

This is GCRA, the virtual-scheduling form of a token bucket: one timestamp
instead of a token count. Its advantage here is booking ahead: the next grant
has a known time, so a waiter can sleep until exactly then instead of polling
for a token.

The schedule lives in this process (RateLimiter), or in a store that other
processes use too (SharedRateLimiter), so that all of them keep one rate together.
Schedule holds the rules either way.
"""

from __future__ import annotations

import math
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Protocol

ROUNDING_S = 1e-9  # the schedule is a sum of floats: 19 * 0.05 is not exactly 0.95


def wait_for(slot: float, now: float, tolerance: float) -> float:
    """How long from now until a slot may be used: 0.0 if it may be used now."""
    wait = slot - tolerance - now
    return wait if wait > ROUNDING_S else 0.0


def upcoming(next_slot: float, now: float, tolerance: float) -> tuple[float, float]:
    """(the slot the next grant gets, how long it waits), given the schedule's next slot."""
    slot = max(next_slot, now)
    return slot, wait_for(slot, now, tolerance)


def first_seq() -> int:
    """Where a store's count of schedule changes starts: the time in microseconds, not
    zero. One made again after the store lost its data then starts above every number
    the old one gave out, so a grant from before cannot pass for one of its own."""
    return time.time_ns() // 1000


@dataclass(frozen=True)
class Grant:
    """Permission to start one new session."""

    wait: float  # seconds until it may be used
    slot: float  # its place in the schedule
    seq: int = 0  # which change to the schedule made it; 0: not from a schedule


class Schedule:
    """When the next new session may start, and the rules for handing that out.

    Two values: the time of the next free slot, and a count of the changes made to it.
    The count gives every grant a number of its own, so a grant can be returned once
    and only while it is the latest change: sent twice, or after someone else took a
    slot, the return finds another number and does nothing.

    Not thread-safe: whoever keeps one makes each call atomic. A store elsewhere
    (Redis, DynamoDB) keeps the same two values and applies the same rules; its count
    must not start over when its data is lost, or a grant from before could match.
    """

    def __init__(self) -> None:
        self._next = -math.inf  # nothing handed out yet
        self._seq = 0

    def take(self, now: float, interval: float, tolerance: float) -> Grant | None:
        """The next slot if it may be used now, up to `tolerance` ahead of its time;
        otherwise None, and nothing changes."""
        slot, wait = upcoming(self._next, now, tolerance)
        return None if wait else self._hand_out(slot, wait, interval)

    def book(self, now: float, interval: float, tolerance: float) -> Grant:
        """The next slot whenever it is: the grant's wait says how long from now."""
        slot, wait = upcoming(self._next, now, tolerance)
        return self._hand_out(slot, wait, interval)

    def give_back(self, grant: Grant) -> None:
        """Free an unused grant's slot, if it is still the latest change. Otherwise it
        lapses: handing the slot out again would let two callers share it."""
        if self._seq and grant.seq == self._seq:  # a new schedule has nothing to return
            self._next = grant.slot
            self._seq += 1  # returned: its number is spent

    def _hand_out(self, slot: float, wait: float, interval: float) -> Grant:
        self._next = slot + interval
        self._seq += 1
        return Grant(wait, slot, self._seq)


def _spacing(rate: float, burst: float) -> tuple[float, float]:
    """(interval between grants, how far ahead of schedule a grant may be used)."""
    if rate <= 0 or burst < 1:
        raise ValueError("rate must be > 0 and burst >= 1")
    interval = 1.0 / rate
    return interval, (burst - 1) * interval


class RateLimiter:
    """`rate` grants per second, of which up to `burst` may come at once."""

    def __init__(self, rate: float, clock: Callable[[], float], burst: float = 1) -> None:
        """clock should be monotonic: a wall clock stepping back would block every grant
        for as long as the step."""
        self._interval, self._tolerance = _spacing(rate, burst)
        self.rate = rate
        self.burst = burst
        self._clock = clock
        self._schedule = Schedule()
        self._lock = threading.Lock()

    def try_take(self) -> Grant | None:
        """A grant usable right now, or None."""
        with self._lock:
            return self._schedule.take(self._clock(), self._interval, self._tolerance)

    def reserve(self) -> Grant:
        """Book the next grant, usable after its `wait` seconds."""
        with self._lock:
            return self._schedule.book(self._clock(), self._interval, self._tolerance)

    def give_back(self, grant: Grant) -> None:
        """Return an unused grant. Only the latest one can be, and only once."""
        with self._lock:
            self._schedule.give_back(grant)

    def _reset_after_fork(self) -> None:
        self._lock = threading.Lock()


class SharedSchedule(Protocol):
    """Where a schedule shared by several processes is kept: any SessionStore."""

    def take_grant(self, now: float, interval_s: float, tolerance_s: float) -> Grant | None: ...

    def book_grant(self, now: float, interval_s: float, tolerance_s: float) -> Grant: ...

    def return_grant(self, grant: Grant) -> None: ...


class SharedRateLimiter:
    """The same limit on a schedule kept in a store: every process on that store draws
    from it. Each call is a round trip to the store and fails the way the store does."""

    def __init__(
        self, schedule: SharedSchedule, rate: float, clock: Callable[[], float], burst: float = 1
    ) -> None:
        """clock: the time handed to the store, the same one its leases are timed by.
        A store with a clock of its own goes by that one instead."""
        self._interval, self._tolerance = _spacing(rate, burst)
        self._schedule = schedule
        self._clock = clock

    def try_take(self) -> Grant | None:
        return self._schedule.take_grant(self._clock(), self._interval, self._tolerance)

    def reserve(self) -> Grant:
        return self._schedule.book_grant(self._clock(), self._interval, self._tolerance)

    def give_back(self, grant: Grant) -> None:
        self._schedule.return_grant(grant)

    def _reset_after_fork(self) -> None:
        return None


_NO_LIMIT = Grant(0.0, 0.0)


class Unlimited:
    """Stand-in when the rate limit is turned off."""

    def try_take(self) -> Grant:
        return _NO_LIMIT

    def reserve(self) -> Grant:
        return _NO_LIMIT

    def give_back(self, grant: Grant) -> None:
        return None

    def _reset_after_fork(self) -> None:
        return None


def limiter(
    rate: float | None,
    burst: float,
    clock: Callable[[], float],
    shared: SharedSchedule | None = None,
) -> RateLimiter | SharedRateLimiter | Unlimited:
    """shared: keep the schedule there instead of in this process."""
    if rate is None:
        return Unlimited()
    if shared is not None:
        return SharedRateLimiter(shared, rate, clock, burst)
    return RateLimiter(rate, clock, burst)
