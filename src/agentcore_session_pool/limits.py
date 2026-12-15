"""Rate limit for starting new sessions.

AgentCore allows 25 new sessions per second per account, shared by every
endpoint and every process. Going over it gets requests throttled, so the
pool keeps itself under a configured rate and waits for a returned session
(or its turn for a new one) instead.

This is GCRA, the virtual-scheduling form of a token bucket: one timestamp
instead of a token count. Its advantage here is booking ahead: the next grant
has a known time, so a waiter can sleep until exactly then instead of polling
for a token.
"""

from __future__ import annotations

import threading
from collections.abc import Callable
from dataclasses import dataclass

_ROUNDING_S = 1e-9  # the schedule is a sum of floats: 19 * 0.05 is not exactly 0.95


@dataclass(frozen=True)
class Grant:
    """Permission to start one new session."""

    wait: float  # seconds until it may be used
    slot: float  # its place in the schedule


class RateLimiter:
    """`rate` grants per second, of which up to `burst` may come at once."""

    def __init__(self, rate: float, clock: Callable[[], float], burst: float = 1) -> None:
        """clock should be monotonic: a wall clock stepping back would block every grant
        for as long as the step."""
        if rate <= 0 or burst < 1:
            raise ValueError("rate must be > 0 and burst >= 1")
        self.rate = rate
        self.burst = burst
        self._interval = 1.0 / rate
        self._tolerance = (self.burst - 1) * self._interval
        self._clock = clock
        self._next = clock()  # schedule time of the next grant
        self._lock = threading.Lock()

    def try_take(self) -> Grant | None:
        """A grant usable right now, or None."""
        with self._lock:
            grant = self._upcoming()
            if grant.wait:
                return None
            self._next = grant.slot + self._interval
            return grant

    def reserve(self) -> Grant:
        """Book the next grant, usable after its `wait` seconds."""
        with self._lock:
            grant = self._upcoming()
            self._next = grant.slot + self._interval
            return grant

    def _upcoming(self) -> Grant:
        now = self._clock()
        slot = max(self._next, now)
        wait = slot - self._tolerance - now
        return Grant(wait if wait > _ROUNDING_S else 0.0, slot)

    def give_back(self, grant: Grant) -> None:
        """Return an unused grant. Only the latest one can be: if someone booked after
        it, handing its slot out again would let two callers share it, so it lapses."""
        with self._lock:
            if self._next == grant.slot + self._interval:
                self._next = grant.slot

    def _reset_after_fork(self) -> None:
        self._lock = threading.Lock()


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
    rate: float | None, burst: float, clock: Callable[[], float]
) -> RateLimiter | Unlimited:
    return Unlimited() if rate is None else RateLimiter(rate, clock, burst)
