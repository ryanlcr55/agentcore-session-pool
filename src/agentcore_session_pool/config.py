"""Configuration: plain dataclasses, loadable from YAML."""

from __future__ import annotations

import dataclasses
import os
import re
import types
import typing
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

_DAYS = ["mon", "tue", "wed", "thu", "fri", "sat", "sun"]


class ConfigError(ValueError):
    pass


@dataclass
class RuntimeConfig:
    arn: str = ""
    qualifier: str = "DEFAULT"
    region: str = ""


@dataclass
class PoolConfig:
    capacity: int = 100  # most sessions this pool will ever hold at once
    acquire_timeout_s: float = 2.0
    on_exhausted: str = "error"  # error | overflow
    lease_ttl_s: float = 120.0  # must exceed the longest single request
    # AgentCore starts at most 25 new sessions/s per account, across every endpoint and
    # process. Stay under it; with several processes, divide. None = no limit.
    max_new_sessions_per_s: float | None = 20.0
    # How many of those may start back to back after a quiet spell. At most
    # rate + burst - 1 start in any one second: 24 with the defaults.
    new_session_burst: int = 5
    max_waiters: int | None = None  # callers allowed to wait at once; None = any, 0 = never wait
    housekeeping_interval_s: float = 5.0  # borrowing takes back expired leases this often


@dataclass
class SessionConfig:
    idle_timeout_s: float | None = None  # None ("auto") = ask the runtime
    max_lifetime_s: float | None = None
    safety_margin_s: float = 60.0  # don't lend a session this close to idle expiry
    lifetime_margin_s: float = 600.0  # don't lend a session this close to max lifetime
    on_retire: str = "expire"  # expire | stop


@dataclass
class Window:
    start: str  # "HH:MM" local time
    duration_s: float
    min_free: int
    days: list[str] = field(default_factory=lambda: list(_DAYS))

    def active(self, local: datetime) -> bool:
        hh, mm = (int(x) for x in self.start.split(":"))
        for back in (0, 1):  # a window may have started yesterday
            day = local - timedelta(days=back)
            begin = day.replace(hour=hh, minute=mm, second=0, microsecond=0)
            if _DAYS[begin.weekday()] in self.days and begin <= local < begin + timedelta(
                seconds=self.duration_s
            ):
                return True
        return False


@dataclass
class KeepWarmConfig:
    min_free: int = 0  # 0 = never keep anything alive: no extra cost
    lead_s: float = 60.0  # ping this long before a session would stop being lendable
    timezone: str = "UTC"
    schedule: list[Window] = field(default_factory=list)

    def effective_min_free(self, now: float) -> int:
        if not self.schedule:
            return self.min_free
        local = datetime.fromtimestamp(now, ZoneInfo(self.timezone))
        return max([self.min_free] + [w.min_free for w in self.schedule if w.active(local)])


@dataclass
class Config:
    runtime: RuntimeConfig = field(default_factory=RuntimeConfig)
    pool: PoolConfig = field(default_factory=PoolConfig)
    session: SessionConfig = field(default_factory=SessionConfig)
    keep_warm: KeepWarmConfig = field(default_factory=KeepWarmConfig)

    def validate(self) -> Config:
        _check_types(self, "")
        p, s, k = self.pool, self.session, self.keep_warm
        if p.capacity < 1:
            raise ConfigError("pool.capacity must be >= 1")
        if p.on_exhausted not in ("error", "overflow"):
            raise ConfigError("pool.on_exhausted must be 'error' or 'overflow'")
        if s.on_retire not in ("expire", "stop"):
            raise ConfigError("session.on_retire must be 'expire' or 'stop'")
        if p.lease_ttl_s <= 0 or p.acquire_timeout_s < 0:
            raise ConfigError("pool.lease_ttl_s must be > 0 and acquire_timeout_s >= 0")
        if p.max_new_sessions_per_s is not None and p.max_new_sessions_per_s <= 0:
            raise ConfigError("pool.max_new_sessions_per_s must be > 0, or null for no limit")
        if p.new_session_burst < 1:
            raise ConfigError("pool.new_session_burst must be >= 1")
        if p.max_waiters is not None and p.max_waiters < 0:
            raise ConfigError("pool.max_waiters must be >= 0, or null for no limit")
        if p.housekeeping_interval_s <= 0:
            raise ConfigError("pool.housekeeping_interval_s must be > 0")
        if k.min_free < 0 or any(w.min_free < 0 for w in k.schedule):
            raise ConfigError("keep_warm.min_free must be >= 0")
        if max([k.min_free] + [w.min_free for w in k.schedule]) > p.capacity:
            raise ConfigError("keep_warm.min_free can't exceed pool.capacity")
        try:
            ZoneInfo(k.timezone)
        except (ZoneInfoNotFoundError, ValueError) as e:
            raise ConfigError(f"keep_warm.timezone {k.timezone!r} is not a known time zone") from e
        for w in k.schedule:
            if not set(w.days) <= set(_DAYS):
                raise ConfigError(f"keep_warm.schedule days must be among {_DAYS}")
            if not _is_hhmm(w.start):
                raise ConfigError(
                    f"keep_warm.schedule start {w.start!r} must be a quoted 'HH:MM' string"
                    " (YAML reads an unquoted 11:55 as a number)"
                )
            if w.duration_s <= 0:
                raise ConfigError("keep_warm.schedule duration_s must be > 0")
        return self

    def validate_lifecycle(self, idle_timeout_s: float, max_lifetime_s: float) -> None:
        """Checks that need the resolved runtime timeouts."""
        s, k = self.session, self.keep_warm
        if s.safety_margin_s >= idle_timeout_s:
            raise ConfigError("session.safety_margin_s must be smaller than the idle timeout")
        if s.lifetime_margin_s >= max_lifetime_s:
            raise ConfigError("session.lifetime_margin_s must be smaller than the max lifetime")
        if k.lead_s >= idle_timeout_s - s.safety_margin_s:
            raise ConfigError("keep_warm.lead_s leaves no room before the idle cutoff")


def _is_hhmm(value: object) -> bool:
    m = re.fullmatch(r"(\d{1,2}):(\d{2})", value) if isinstance(value, str) else None
    return m is not None and int(m[1]) < 24 and int(m[2]) < 60


def _type_ok(value: object, hint: Any) -> bool:
    origin = typing.get_origin(hint)
    if origin in (types.UnionType, typing.Union):
        return any(_type_ok(value, h) for h in typing.get_args(hint))
    if hint is type(None):
        return value is None
    if isinstance(value, bool):  # bool is an int subclass: True is not a capacity
        return hint is bool
    if hint is float:
        return isinstance(value, int | float)
    if origin is list:
        (item,) = typing.get_args(hint)
        return isinstance(value, list) and all(_type_ok(v, item) for v in value)
    return isinstance(value, hint)


def _check_types(obj: object, path: str) -> None:
    """Every field must match its annotation, e.g. capacity: "100" (quoted in YAML) fails here
    with a clear message instead of a TypeError deep inside the pool."""
    hints = typing.get_type_hints(type(obj))
    for f in dataclasses.fields(obj):  # type: ignore[arg-type]
        value, hint, name = getattr(obj, f.name), hints[f.name], f"{path}{f.name}"
        if not _type_ok(value, hint):
            expected = getattr(hint, "__name__", str(hint))
            raise ConfigError(f"{name} must be {expected}, not {value!r}")
        for i, item in enumerate(value if isinstance(value, list) else [value]):
            if dataclasses.is_dataclass(item):
                _check_types(item, f"{name}[{i}]." if isinstance(value, list) else f"{name}.")


def _auto(key: str, v: object) -> float | None:
    if v is None or v == "auto":
        return None
    if isinstance(v, bool) or not isinstance(v, int | float):
        raise ConfigError(f"session.{key} must be a number or 'auto', not {v!r}")
    return float(v)


def _mapping(v: object, name: str) -> dict[str, Any]:
    if v is None:
        return {}
    if not isinstance(v, dict):
        raise ConfigError(f"{name} must be a mapping, not {v!r}")
    return dict(v)


def from_dict(d: dict[str, Any] | None) -> Config:
    d = _mapping(d, "the configuration")
    sess = _mapping(d.get("session"), "session")
    for key in ("idle_timeout_s", "max_lifetime_s"):
        sess[key] = _auto(key, sess.get(key))
    kw = _mapping(d.get("keep_warm"), "keep_warm")
    schedule = kw.get("schedule") or []
    if not isinstance(schedule, list):
        raise ConfigError("keep_warm.schedule must be a list of windows")
    try:
        kw["schedule"] = [Window(**_mapping(w, "keep_warm.schedule[]")) for w in schedule]
        cfg = Config(
            runtime=RuntimeConfig(**_mapping(d.get("runtime"), "runtime")),
            pool=PoolConfig(**_mapping(d.get("pool"), "pool")),
            session=SessionConfig(**sess),
            keep_warm=KeepWarmConfig(**kw),
        )
    except TypeError as e:  # unknown or missing key
        raise ConfigError(str(e)) from e
    return cfg.validate()


def load_config(path: str | os.PathLike[str]) -> Config:
    import yaml

    with open(path, encoding="utf-8") as f:
        return from_dict(yaml.safe_load(f))
