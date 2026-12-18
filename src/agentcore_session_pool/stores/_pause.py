"""The pause a shared store takes after it found its server out of reach.

While the server is down, every caller would otherwise sit out a timeout of its own.
So once a call finds it down, every call fails at once for outage_pause_s; then one
call (half-open) tries again while the rest still fail at once, until it has its answer.
"""

from __future__ import annotations

import time

from ..errors import StoreUnavailable

_monotonic = time.monotonic  # what "try again in a moment" is timed by


class OutagePause:
    def __init__(self, server: str, pause_s: float) -> None:
        """server: how error messages name it, e.g. "redis"."""
        self._server = server
        self._pause_s = pause_s
        self.try_again_at: float | None = None  # set while the server is unreachable
        self._because = ""

    def check(self) -> None:
        """Before a call: raise StoreUnavailable while the pause lasts. The first call
        after it goes through, and the pause is put off for the others until that call
        has its answer (answered() or down())."""
        try_again_at = self.try_again_at
        if try_again_at is None:  # reachable when last tried
            return
        now = _monotonic()
        if now < try_again_at:
            raise StoreUnavailable(f"{self._server}, a moment ago: {self._because}")
        self.try_again_at = now + self._pause_s

    def answered(self) -> None:
        """The server answered, an error included, or this process was too busy to ask
        it: nothing to wait out."""
        self.try_again_at = None

    def down(self, because: object) -> None:
        """The server could not be reached: pause."""
        self._because = str(because)
        self.try_again_at = _monotonic() + self._pause_s
