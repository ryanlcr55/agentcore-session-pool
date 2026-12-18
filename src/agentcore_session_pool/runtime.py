"""What the pool needs from AgentCore Runtime, and a boto3 adapter for it."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any, Protocol

from .errors import ConfigError

if TYPE_CHECKING:
    from botocore.config import Config

    from .config import RuntimeConfig


class RuntimeClient(Protocol):
    def get_lifecycle(self) -> tuple[float, float]:
        """(idle_timeout_s, max_lifetime_s) as configured on the runtime."""

    def ping(self, session_id: str) -> bool:
        """Cheap invoke that restarts the idle timer. True if it landed on a new microVM."""

    def stop(self, session_id: str) -> None:
        """Terminate the session's microVM now. Raise if that could not be done, so the
        pool tries again; a session that is already gone is not an error."""


class BotoRuntime:
    """The pool's calls to a runtime through boto3: GetAgentRuntime, a ping
    (InvokeAgentRuntime) and StopRuntimeSession.

    The agent must answer {"action": "ping"} without calling a model and include
    {"cold_start": bool} in the reply -- see agentcore_session_pool.agent.warm_guard.
    """

    def __init__(
        self,
        arn: str,
        *,
        region: str | None = None,
        qualifier: str = "DEFAULT",
        config: Config | None = None,
        session: Any = None,
    ) -> None:
        """arn: the agent runtime's ARN. region: left out, the ARN's.
        config: botocore settings for both clients, e.g. timeouts and retries. Left
        out, boto3's own apply: 60 s to connect, 60 s to read, its default retries.
        session: a boto3 Session to make the clients from (a profile, credentials);
        left out, boto3's default session."""
        region = region or _region_of(arn)
        if session is None:
            import boto3

            session = boto3
        self.arn, self.qualifier = arn, qualifier
        self._data = session.client("bedrock-agentcore", region_name=region, config=config)
        self._control = session.client(
            "bedrock-agentcore-control", region_name=region, config=config
        )

    @classmethod
    def from_config(
        cls, runtime: RuntimeConfig, *, config: Config | None = None, session: Any = None
    ) -> BotoRuntime:
        """From a configuration's runtime section: BotoRuntime.from_config(cfg.runtime).
        Its region, if empty, is the ARN's."""
        if not runtime.arn:
            raise ConfigError("runtime.arn is required to call a runtime")
        return cls(
            runtime.arn,
            region=runtime.region or None,
            qualifier=runtime.qualifier,
            config=config,
            session=session,
        )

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


def _region_of(arn: str) -> str:
    """arn:aws:bedrock-agentcore:<region>:<account>:runtime/<id> -> <region>."""
    parts = arn.split(":")
    if len(parts) < 6 or parts[0] != "arn" or not parts[3]:
        raise ValueError(f"no region in {arn!r}: give region, or the runtime's full ARN")
    return parts[3]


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
