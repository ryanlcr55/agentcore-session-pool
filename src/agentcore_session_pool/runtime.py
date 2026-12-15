"""What the pool needs from AgentCore Runtime, and a boto3 adapter for it."""

from __future__ import annotations

import contextlib
import json
from typing import Protocol


class RuntimeClient(Protocol):
    def get_lifecycle(self) -> tuple[float, float]:
        """(idle_timeout_s, max_lifetime_s) as configured on the runtime."""

    def ping(self, session_id: str) -> bool:
        """Cheap invoke that restarts the idle timer. True if it landed on a new microVM."""

    def stop(self, session_id: str) -> None:
        """Terminate the session's microVM now. Raise if that could not be done, so the
        pool tries again; a session that is already gone is not an error."""


class BotoRuntime:
    """Adapter for a real runtime. Not yet run against a real runtime: verify it in a
    test environment before relying on it.

    The agent must answer {"action": "ping"} without calling a model and include
    {"cold_start": bool} in the reply -- see agentcore_session_pool.agent.warm_guard.
    """

    def __init__(self, arn: str, region: str, qualifier: str = "DEFAULT") -> None:
        import boto3

        self.arn, self.qualifier = arn, qualifier
        self._data = boto3.client("bedrock-agentcore", region_name=region)
        self._control = boto3.client("bedrock-agentcore-control", region_name=region)

    def get_lifecycle(self) -> tuple[float, float]:
        runtime_id = self.arn.rsplit("/", 1)[-1]
        cfg = self._control.get_agent_runtime(agentRuntimeId=runtime_id)
        life = cfg.get("lifecycleConfiguration") or {}
        return (
            float(life.get("idleRuntimeSessionTimeout", 900)),
            float(life.get("maxLifetime", 28800)),
        )

    def ping(self, session_id: str) -> bool:
        resp = self._data.invoke_agent_runtime(
            agentRuntimeArn=self.arn,
            qualifier=self.qualifier,
            runtimeSessionId=session_id,
            payload=json.dumps({"action": "ping"}).encode(),
        )
        body = json.loads(resp["response"].read() or b"{}")
        return bool(body.get("cold_start", False))

    def stop(self, session_id: str) -> None:
        already_gone = self._data.exceptions.ResourceNotFoundException
        with contextlib.suppress(already_gone):  # terminated before we asked: fine
            self._data.stop_runtime_session(
                agentRuntimeArn=self.arn,
                qualifier=self.qualifier,
                runtimeSessionId=session_id,
            )
