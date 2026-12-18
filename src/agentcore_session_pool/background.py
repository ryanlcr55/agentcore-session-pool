"""Best-effort work kept off the request path: stopping sessions and housekeeping.

Nothing is ever dropped: when the queue is full, or no thread can be started,
the caller runs the work itself. That slows it down (back-pressure) instead of
losing a stop. Worker threads start on demand and exit after IDLE_EXIT_S without
work, so a pool that is no longer used leaves no threads behind.
"""

from __future__ import annotations

import logging
import queue
import threading
import time
from collections.abc import Callable

_log = logging.getLogger(__name__)

MAX_PENDING = 10_000
IDLE_EXIT_S = 60.0


class Background:
    """Up to `threads` daemon threads draining a bounded queue. threads=0 runs work inline."""

    def __init__(self, threads: int) -> None:
        if threads < 0:
            raise ValueError("background threads must be >= 0")
        self._threads = threads
        self._reset_after_fork()

    def _reset_after_fork(self) -> None:
        """Also the initial state. In a forked child the parent's threads don't exist
        and its queued work is the parent's to do."""
        self._queue: queue.Queue[Callable[[], object]] = queue.Queue(MAX_PENDING)
        self._lock = threading.Lock()
        self._alive = 0

    def submit(self, work: Callable[[], object]) -> None:
        if self._threads == 0:
            self._run(work)
            return
        try:
            self._queue.put_nowait(work)
        except queue.Full:
            self._run(work)
            return
        with self._lock:
            if self._alive >= self._threads:
                return
            self._alive += 1
            name = f"agentcore-session-pool-background-{self._alive}"
        try:
            threading.Thread(target=self._loop, name=name, daemon=True).start()
        except RuntimeError:  # no new threads, e.g. at interpreter shutdown: do the work here
            with self._lock:
                self._alive -= 1
            self._drain()

    def join(self, timeout: float) -> bool:
        """Wait until everything queued so far has run. False if timeout ran out first."""
        deadline = time.monotonic() + timeout
        done = self._queue.all_tasks_done
        with done:
            while self._queue.unfinished_tasks:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                done.wait(remaining)
        return True

    def _drain(self) -> None:
        while True:
            try:
                work = self._queue.get_nowait()
            except queue.Empty:
                return
            try:
                self._run(work)
            finally:
                self._queue.task_done()

    def _loop(self) -> None:
        tasks = self._queue  # a fork gives the child a new queue; this thread keeps its own
        while True:
            try:
                work = tasks.get(timeout=IDLE_EXIT_S)
            except queue.Empty:
                with self._lock:
                    if tasks.empty():  # submit() starts a new thread if work comes later
                        self._alive -= 1
                        return
                continue
            try:
                self._run(work)
            except BaseException:
                with self._lock:
                    self._alive -= 1
                raise
            finally:
                tasks.task_done()
                del work  # don't keep the last task (and the pool it belongs to) alive while idle

    @staticmethod
    def _run(work: Callable[[], object]) -> None:
        try:
            work()
        except Exception:  # each task handles its own errors; this only keeps the thread alive
            _log.exception("session pool background task failed")
