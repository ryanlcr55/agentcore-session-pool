"""The pool from asyncio: `async with pool.session()` and the *_async methods."""

from __future__ import annotations

import asyncio
import contextvars
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

from agentcore_session_pool import MemoryStore, PoolExhausted, _aio
from support import REAL_TIME, make

REQUEST = contextvars.ContextVar("request", default=None)


def real_pool(capacity=1, **over):
    """Async tests wait for real: the pool's clocks are the real ones."""
    return make(capacity=capacity, clock=REAL_TIME, **over)


class AsyncSession(unittest.IsolatedAsyncioTestCase):
    async def test_a_session_is_lent_and_returned(self):
        pool, _, _ = real_pool()
        async with pool.session() as s:
            self.assertEqual(pool.state().leased, 1)
            self.assertTrue(s.id)
        self.assertEqual((pool.state().free, pool.state().leased), (1, 0))
        async with pool.session() as again:
            self.assertEqual(again.id, s.id)
            self.assertTrue(again.lease.reused)

    async def test_an_error_inside_retires_the_session(self):
        pool, _, runtime = real_pool()
        with self.assertRaises(ValueError):
            async with pool.session() as s:
                raise ValueError("the agent failed")
        self.assertEqual(runtime.stopped, [s.id])
        self.assertEqual(pool.state().total, 0)

    async def test_a_cancelled_request_retires_its_session(self):
        # Cancelled mid-request, e.g. the client went away: unknown state, not lent again.
        pool, _, runtime = real_pool()
        started = asyncio.Event()

        async def request():
            async with pool.session():
                started.set()
                await asyncio.sleep(10)

        task = asyncio.create_task(request())
        await started.wait()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual((len(runtime.stopped), pool.state().total), (1, 0))

    async def test_the_same_session_works_without_async(self):
        pool, _, _ = real_pool()
        with pool.session() as s:
            self.assertEqual(pool.state().leased, 1)
        self.assertEqual((pool.state().free, s.healthy), (1, True))

    async def test_renew_and_report_have_async_forms(self):
        pool, _, _ = real_pool()
        async with pool.session() as s:
            self.assertTrue(await s.renew_async())
        async with pool.session() as s:
            await s.report_async(cold=True)  # a reused session that says cold: false warm
        self.assertEqual(pool.stats.false_warm, 1)

    async def test_acquire_and_release_have_async_forms(self):
        pool, _, _ = real_pool()
        lease = await pool.acquire_async()
        await pool.release_async(lease, healthy=True, cold=False)
        self.assertEqual(pool.state().free, 1)


class WaitingWithoutBlocking(unittest.IsolatedAsyncioTestCase):
    async def test_a_caller_that_waits_leaves_the_event_loop_free(self):
        pool, _, _ = real_pool(capacity=1)
        held = await pool.acquire_async()
        ticks = 0

        async def ticker():
            nonlocal ticks
            while True:
                ticks += 1
                await asyncio.sleep(0.005)

        ticking = asyncio.create_task(ticker())
        waiter = asyncio.create_task(pool.acquire_async(timeout=2))
        await asyncio.sleep(0.2)
        self.assertGreater(ticks, 10)  # the loop kept running while the waiter waited
        self.assertEqual(pool.waiting, 1)

        await pool.release_async(held)
        got = await asyncio.wait_for(waiter, 2)
        ticking.cancel()
        self.assertEqual(got.session_id, held.session_id)

    async def test_waiting_callers_do_not_take_the_loops_own_threads(self):
        # The default executor is the application's: a waiter must not hold one of its
        # threads, or the application's own to_thread() calls queue behind the pool.
        asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(max_workers=1))
        pool, _, _ = real_pool(capacity=1)
        held = await pool.acquire_async()
        waiter = asyncio.create_task(pool.acquire_async(timeout=2))
        await asyncio.sleep(0.05)

        started = time.monotonic()
        await asyncio.wait_for(asyncio.to_thread(lambda: None), 1)
        self.assertLess(time.monotonic() - started, 0.5)

        await pool.release_async(held)
        await asyncio.wait_for(waiter, 2)

    async def test_a_wait_that_runs_out_raises(self):
        pool, _, _ = real_pool(capacity=1)
        held = await pool.acquire_async()
        with self.assertRaises(PoolExhausted):
            await pool.acquire_async(timeout=0.05)
        await pool.release_async(held)

    async def test_many_callers_take_turns(self):
        pool, _, _ = real_pool(capacity=2, pool={"acquire_timeout_s": 10})
        used = set()

        async def request():
            async with pool.session() as s:
                used.add(s.id)
                await asyncio.sleep(0.002)

        await asyncio.wait_for(asyncio.gather(*(request() for _ in range(60))), 20)
        self.assertEqual(len(used), 2)
        self.assertEqual((pool.state().free, pool.state().leased, pool.waiting), (2, 0, 0))


class CancelledWhileWaiting(unittest.IsolatedAsyncioTestCase):
    """A caller cancelled before it got its session never sees it: the pool takes it
    back, instead of leaving it leased until the lease runs out and it is stopped."""

    async def test_a_session_found_after_the_caller_left_goes_back(self):
        pool, _, runtime = real_pool(capacity=1)
        held = await pool.acquire_async()
        waiter = asyncio.create_task(pool.acquire_async(timeout=2))
        await asyncio.sleep(0.05)
        waiter.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiter

        await pool.release_async(held)
        await self.settled(pool)
        self.assertEqual((pool.state().free, pool.state().leased), (1, 0))
        self.assertEqual(runtime.stopped, [])

    async def test_a_session_got_from_a_slow_store_after_the_caller_left_goes_back(self):
        go = threading.Event()

        class Slow(MemoryStore):
            def register(self, *args):
                go.wait(2)
                return super().register(*args)

        pool, _, _ = real_pool(capacity=1, store=Slow())
        caller = asyncio.create_task(pool.acquire_async())
        await asyncio.sleep(0.05)
        caller.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await caller

        go.set()
        await self.settled(pool)
        self.assertEqual((pool.state().free, pool.state().leased), (1, 0))

    async def settled(self, pool):
        """Until the one session is back, or 2 s."""
        deadline = time.monotonic() + 2
        while pool.state().free != 1 and time.monotonic() < deadline:
            await asyncio.sleep(0.01)

    async def test_a_cancel_that_lands_after_the_session_was_found_gives_it_back(self):
        # The session is in hand, the caller just has not resumed yet, when it is cancelled.
        go, found = threading.Event(), threading.Event()

        class Held(MemoryStore):
            def register(self, *args):
                go.wait(2)  # until the loop is busy below, so the order is certain
                lease = super().register(*args)
                found.set()
                return lease

        pool, _, _ = real_pool(capacity=1, store=Held())
        loop = asyncio.get_running_loop()
        caller = asyncio.create_task(pool.acquire_async())
        await asyncio.sleep(0)

        def cancel_once_it_is_handed_over():  # holds the loop meanwhile
            go.set()
            found.wait(2)
            time.sleep(0.05)  # the hand-over is queued on the loop by now
            loop.call_soon(caller.cancel)  # after the hand-over, before the caller resumes

        loop.call_soon(cancel_once_it_is_handed_over)
        with self.assertRaises(asyncio.CancelledError):
            await caller
        await self.settled(pool)
        self.assertEqual((pool.state().free, pool.state().leased), (1, 0))

    async def test_a_return_is_made_even_if_its_caller_is_cancelled(self):
        go = threading.Event()

        class SlowReturn(MemoryStore):
            def release(self, *args, **kwargs):
                go.wait(2)
                return super().release(*args, **kwargs)

        pool, _, _ = real_pool(store=SlowReturn())
        lease = await pool.acquire_async()
        returning = asyncio.create_task(pool.release_async(lease))
        await asyncio.sleep(0.02)
        returning.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await returning
        go.set()
        await self.settled(pool)
        self.assertEqual((pool.state().free, pool.state().leased), (1, 0))

    async def test_a_return_that_fails_after_its_caller_left_is_logged(self):
        # Nobody is left to raise it to; it must not vanish.
        go = threading.Event()

        class Broken(MemoryStore):
            def release(self, *args, **kwargs):
                go.wait(2)
                raise ValueError("a bug in the store")

        pool, _, _ = real_pool(store=Broken())
        lease = await pool.acquire_async()
        returning = asyncio.create_task(pool.release_async(lease))
        await asyncio.sleep(0.02)
        with self.assertLogs("agentcore_session_pool.pool", "ERROR") as logs:
            returning.cancel()
            go.set()
            with self.assertRaises(asyncio.CancelledError):
                await returning
            await asyncio.sleep(0.1)
        self.assertIn("a bug in the store", "\n".join(logs.output))


class NoThreadToBeHad(unittest.IsolatedAsyncioTestCase):
    """A process at its thread limit, as with thousands of waiting callers."""

    def no_threads(self):
        return mock.patch.object(
            _aio.threading.Thread, "start", side_effect=RuntimeError("can't start new thread")
        )

    async def test_a_return_is_made_on_the_loop_rather_than_lost(self):
        pool, _, _ = real_pool()
        lease = await pool.acquire_async()
        with self.no_threads():
            await pool.release_async(lease)
        self.assertEqual((pool.state().free, pool.state().leased), (1, 0))

    async def test_a_session_block_still_returns_its_session(self):
        pool, _, _ = real_pool()
        s = pool.session()
        await s.__aenter__()
        with self.no_threads():
            await s.__aexit__(None, None, None)
        self.assertEqual((pool.state().free, pool.state().leased), (1, 0))

    async def test_a_borrow_fails_without_taking_anything(self):
        pool, _, _ = real_pool()
        with self.no_threads(), self.assertRaises(RuntimeError):
            await pool.acquire_async()
        self.assertEqual(pool.state().total, 0)


class Context(unittest.IsolatedAsyncioTestCase):
    async def test_the_store_and_runtime_see_the_callers_context(self):
        # E.g. a tracing span or a request id set by the web framework.
        seen = []

        class Watching(MemoryStore):
            def register(self, *args):
                seen.append(REQUEST.get())
                return super().register(*args)

            def release(self, *args, **kwargs):
                seen.append(REQUEST.get())
                return super().release(*args, **kwargs)

        pool, _, _ = real_pool(store=Watching())
        REQUEST.set("req-1")
        async with pool.session():
            pass
        self.assertEqual(seen, ["req-1", "req-1"])


class OneBlockAtATime(unittest.IsolatedAsyncioTestCase):
    async def test_a_session_block_cannot_be_entered_twice(self):
        pool, _, _ = real_pool(capacity=2)
        block = pool.session()
        async with block:
            with self.assertRaises(RuntimeError):
                async with block:
                    pass
            with self.assertRaises(RuntimeError), block:
                pass
        self.assertEqual(
            (pool.state().free, pool.state().leased, pool.stats.stale_releases), (1, 0, 0)
        )

    async def test_a_finished_block_can_be_used_again(self):
        pool, _, _ = real_pool()
        block = pool.session()
        async with block:
            pass
        with block:
            pass
        self.assertEqual(pool.state().free, 1)

    async def test_an_overflow_session_is_stopped_on_return(self):
        pool, _, runtime = real_pool(capacity=1, pool={"on_exhausted": "overflow"})
        held = await pool.acquire_async()
        async with pool.session(timeout=0.01) as extra:
            self.assertFalse(extra.lease.managed)
        self.assertEqual(runtime.stopped, [extra.id])
        await pool.release_async(held)


class LoopGoneFirst(unittest.TestCase):
    def test_a_session_got_after_the_loop_closed_goes_back(self):
        # The application shuts down while a borrow is still at the store.
        go = threading.Event()

        class Slow(MemoryStore):
            def register(self, *args):
                go.wait(2)
                return super().register(*args)

        pool, _, _ = real_pool(capacity=1, store=Slow())
        loop = asyncio.new_event_loop()
        task = loop.create_task(pool.acquire_async())
        loop.run_until_complete(asyncio.sleep(0.05))
        task.cancel()
        loop.run_until_complete(asyncio.sleep(0))
        loop.close()

        go.set()
        deadline = time.monotonic() + 2
        while pool.state().free != 1 and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertEqual((pool.state().free, pool.state().leased), (1, 0))


if __name__ == "__main__":
    unittest.main()
