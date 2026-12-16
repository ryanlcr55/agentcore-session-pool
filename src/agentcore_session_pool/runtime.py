"""What the pool needs from AgentCore Runtime, and a boto3 adapter for it."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from botocore.config import Config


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

    def __init__(
        self, arn: str, region: str, qualifier: str = "DEFAULT", config: Config | None = None
    ) -> None:
        """config: botocore settings for both clients, e.g. timeouts and retries. Left
        out, boto3's own apply: 60 s to connect, 60 s to read, its default retries."""
        import boto3

        self.arn, self.qualifier = arn, qualifier
        self._data = boto3.client("bedrock-agentcore", region_name=region, config=config)
        self._control = boto3.client("bedrock-agentcore-control", region_name=region, config=config)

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
            contentType="application/json",
            accept="application/json",
            payload=json.dumps({"action": "ping"}).encode(),
        )
        # Only a real true: taking "false" or 1 for a cold start would restart the
        # session's age in the store, and it could be lent past its maximum lifetime.
        return _reply(resp["response"].read()).get("cold_start") is True

    def stop(self, session_id: str) -> None:
        try:
            self._data.stop_runtime_session(
                agentRuntimeArn=self.arn,
                qualifier=self.qualifier,
                runtimeSessionId=session_id,
            )
        except self._data.exceptions.ResourceNotFoundException as error:
            # The runtime gives this same error for a session that is already gone and
            # for a runtime or endpoint that does not exist. Only the first means the
            # job is done, and only that one names the session.
            if session_id not in str(error):
                raise


def _reply(raw: bytes) -> dict[str, object]:
    """The agent's reply as a dict; {} if it is not one. Reads plain JSON, an event
    stream (the last event counts) and JSON encoded twice. Never raises: the call got
    through, so the session is alive whatever its reply looks like."""
    text = raw.decode("utf-8", "replace").strip()
    if text.startswith("data:"):
        events = [line[5:].strip() for line in text.splitlines() if line.startswith("data:")]
        text = events[-1]
    try:
        body = json.loads(text)
        if isinstance(body, str):  # some handlers encode their reply twice
            body = json.loads(body)
    except (ValueError, RecursionError):  # not JSON, or nested too deep to parse
        return {}
    return body if isinstance(body, dict) else {}
