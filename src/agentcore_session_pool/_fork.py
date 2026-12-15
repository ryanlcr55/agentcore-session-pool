"""Give a forked child its own process-local state.

Prefork servers (gunicorn --preload, multiprocessing with the fork start method)
copy the parent's memory into each child: its locks, possibly held by a thread
that does not exist in the child, its background threads' bookkeeping, and the
sessions in a MemoryStore, which would then be lent by parent and child alike.
Objects registered here are reset in the child right after the fork.
"""

from __future__ import annotations

import os
import weakref
from typing import Protocol


class _Resettable(Protocol):
    def _reset_after_fork(self) -> None: ...


_registered: weakref.WeakSet[_Resettable] = weakref.WeakSet()


def reset_in_forked_child(obj: _Resettable) -> None:
    _registered.add(obj)


def _after_fork_in_child() -> None:
    for obj in list(_registered):
        obj._reset_after_fork()


if hasattr(os, "register_at_fork"):  # not on Windows, which cannot fork
    os.register_at_fork(after_in_child=_after_fork_in_child)
