"""Configuration: plain dataclasses, loadable from YAML."""

from __future__ import annotations

import os
import re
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
        p, s, k = self.pool, self.session, self.keep_warm
        if p.capacity < 1:
            raise ConfigError("pool.capacity must be >= 1")
        if p.on_exhausted not in ("error", "overflow"):
            raise ConfigError("pool.on_exhausted must be 'error' or 'overflow'")
        if s.on_retire not in ("expire", "stop"):
            raise ConfigError("session.on_retire must be 'expire' or 'stop'")
        if p.lease_ttl_s <= 0 or p.acquire_timeout_s < 0:
            raise ConfigError("pool.lease_ttl_s must be > 0 and acquire_timeout_s >= 0")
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


def _auto(v: float | str | None) -> float | None:
    return None if v in (None, "auto") else float(v)


def from_dict(d: dict[str, Any] | None) -> Config:
    d = d or {}
    sess = dict(d.get("session") or {})
    for key in ("idle_timeout_s", "max_lifetime_s"):
        sess[key] = _auto(sess.get(key))
    kw = dict(d.get("keep_warm") or {})
    kw["schedule"] = [Window(**w) for w in kw.get("schedule") or []]
    try:
        cfg = Config(
            runtime=RuntimeConfig(**(d.get("runtime") or {})),
            pool=PoolConfig(**(d.get("pool") or {})),
            session=SessionConfig(**sess),
            keep_warm=KeepWarmConfig(**kw),
        )
    except TypeError as e:  # unknown key
        raise ConfigError(str(e)) from e
    return cfg.validate()


def load_config(path: str | os.PathLike[str]) -> Config:
    import yaml

    with open(path, encoding="utf-8") as f:
        return from_dict(yaml.safe_load(f))
