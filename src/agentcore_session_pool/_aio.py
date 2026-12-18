"""Calling the pool from asyncio without blocking the event loop.

The pool's calls block: a borrow may wait for a session, and a store or runtime call
is a network round trip. From a coroutine each runs on a thread of its own, the way
a synchronous caller runs on its own thread, so a caller that waits costs what it
costs there: one parked thread. Not the loop's default executor, which belongs to
the application and has few threads: callers waiting for sessions would fill it.

Once started, a call finishes even if the coroutine that awaits it is cancelled. What
it got for nobody, such as a lease, goes to `abandoned`, e.g. to be given back.
"""

from __future__ import annotations

import asyncio
import contextvars
import logging
import threading
from collections.abc import Callable
from concurrent.futures import Future
from typing import TypeVar

T = TypeVar("T")

_log = logging.getLogger("agentcore_session_pool.pool")


async def in_thread(
    call: Callable[[], T],
    abandoned: Callable[[T], object] | None = None,
    *,
    on_loop_if_no_thread: bool = False,
    expected: tuple[type[Exception], ...] = (),
) -> T:
    """call() on a thread of its own, in the caller's context (contextvars), awaited.

    abandoned: gets what the call returned if the caller was cancelled meanwhile, at
    whatever moment: before the call ended, or after, before the caller resumed.
    on_loop_if_no_thread: when no thread can be started (the process is at its limit),
    run the call on the loop rather than fail. For calls that must happen, like a return,
    and do not wait. Otherwise the caller gets the RuntimeError and nothing is done.
    expected: errors not worth a log when they come after the caller was cancelled;
    any other is logged, as nobody is left to raise it to."""
    loop = asyncio.get_running_loop()
    future: asyncio.Future[T] = loop.create_future()
    context = contextvars.copy_context()

    def give_back(value: T) -> None:
        if abandoned is not None and not _start(lambda: _quietly(abandoned, value)):
            _quietly(abandoned, value)  # on the loop: better than leaving it leased

    def settle(outcome: Future[T]) -> None:  # on the loop
        error = outcome.exception()
        if future.done():  # the caller was cancelled: nobody takes it
            if error is None:
                give_back(outcome.result())
            elif isinstance(error, Exception) and not isinstance(error, expected):
                _log.error("a call failed after its caller was cancelled", exc_info=error)
        elif error is None:
            future.set_result(outcome.result())
        else:
            future.set_exception(error)

    def run() -> None:
        outcome: Future[T] = Future()
        try:
            outcome.set_result(context.run(call))
        except BaseException as error:  # for the awaiting coroutine
            outcome.set_exception(error)
        try:
            loop.call_soon_threadsafe(settle, outcome)
        except RuntimeError:  # the loop has closed
            if outcome.exception() is None and abandoned is not None:
                _quietly(abandoned, outcome.result())

    if not _start(run):
        if not on_loop_if_no_thread:
            raise RuntimeError("no thread could be started for a session pool call")
        return context.run(call)
    try:
        return await future
    except asyncio.CancelledError:
        # Handed over already, but the caller was cancelled before it could resume.
        if future.done() and not future.cancelled() and future.exception() is None:
            give_back(future.result())
        raise


def _start(target: Callable[[], object]) -> bool:
    try:
        threading.Thread(target=target, name="agentcore-session-pool-async", daemon=True).start()
    except RuntimeError:  # can't start new thread
        return False
    return True


def _quietly(give_back: Callable[[T], object], value: T) -> None:
    try:
        give_back(value)
    except Exception:  # nobody is left to raise it to
        _log.exception("could not give back what a cancelled caller was handed")
