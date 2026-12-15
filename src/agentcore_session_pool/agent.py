"""Agent-side helper: tells the caller whether this microVM is brand new.

    from agentcore_session_pool.agent import warm_guard

    @app.entrypoint
    def invoke(payload):
        cold = warm_guard.first_call()
        if payload.get("action") == "ping":
            return {"ok": True, "cold_start": cold}
        result = agent(payload["prompt"], history=payload["history"])
        return {**result, "cold_start": cold}

The flag lives at module level. In a snapshot-restored microVM it is restored
as False, so the first call in every new microVM reports True exactly once.
"""

from __future__ import annotations

import threading


class _WarmGuard:
    def __init__(self) -> None:
        self._served = False
        self._lock = threading.Lock()

    def first_call(self) -> bool:
        with self._lock:
            first = not self._served
            self._served = True
            return first


warm_guard = _WarmGuard()
