"""Count a recurring trouble, and say so in the log once in a while, not every time."""

from __future__ import annotations

import math
import threading
from collections.abc import Callable


class Throttled:
    """One kind of trouble: due() counts one more, and says when to log them."""

    def __init__(self, every_s: float, clock: Callable[[], float]) -> None:
        """clock: a monotonic one, in seconds."""
        self._every_s = every_s
        self._clock = clock
        self._lock = threading.Lock()
        self._unreported = 0
        self._last = -math.inf

    def due(self) -> int:
        """Count one. How many to report now, this one included; 0 while the last report
        is less than every_s old."""
        now = self._clock()
        with self._lock:
            self._unreported += 1
            if 0 <= now - self._last < self._every_s:  # < 0: the clock stepped back
                return 0
            count, self._unreported, self._last = self._unreported, 0, now
            return count
