"""What pool.session() hands out: a `with` / `async with` block around one borrow."""

from __future__ import annotations

from types import TracebackType
from typing import TYPE_CHECKING

from .stores import Lease

if TYPE_CHECKING:
    from .pool import SessionPool


class Borrowed:
    """What `with pool.session()` yields."""

    def __init__(self, pool: SessionPool, lease: Lease) -> None:
        self._pool, self.lease = pool, lease
        self.id = lease.session_id
        self.healthy = True

    def report(self, cold: bool | None) -> None:
        self._pool.report(self.lease, cold)

    def renew(self) -> bool:
        return self._pool.renew(self.lease)

    async def report_async(self, cold: bool | None) -> None:
        await self._pool.report_async(self.lease, cold)

    async def renew_async(self) -> bool:
        return await self._pool.renew_async(self.lease)


class SessionContext:
    """What pool.session() returns: `with` it, or `async with` it in a coroutine. One
    block at a time: call pool.session() again for another."""

    def __init__(self, pool: SessionPool, timeout: float | None) -> None:
        self._pool, self._timeout = pool, timeout
        self._borrowed: Borrowed | None = None

    def __enter__(self) -> Borrowed:
        self._not_in_use()
        self._borrowed = Borrowed(self._pool, self._pool.acquire(self._timeout))
        return self._borrowed

    def __exit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        b = self._finished(kind)
        self._pool.release(b.lease, healthy=b.healthy)

    async def __aenter__(self) -> Borrowed:
        self._not_in_use()
        self._borrowed = Borrowed(self._pool, await self._pool.acquire_async(self._timeout))
        return self._borrowed

    async def __aexit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        b = self._finished(kind)
        await self._pool.release_async(b.lease, healthy=b.healthy)

    def _not_in_use(self) -> None:
        if self._borrowed is not None:
            raise RuntimeError("this session block is in use: call pool.session() again")

    def _finished(self, kind: type[BaseException] | None) -> Borrowed:
        b, self._borrowed = self._borrowed, None
        assert b is not None, "a session is returned only after it was borrowed"
        if kind is not None:  # unknown state after an error, cancellation included
            b.healthy = False  # don't lend it again
        return b
