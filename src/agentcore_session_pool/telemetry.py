"""Send the pool's numbers to CloudWatch or to OpenTelemetry.

Both exporters send the numbers pool.metrics() returns, renamed to each system's
conventions (the tables in README.md list every name). Counts such as reused and created
are totals since the process started: CloudWatch is sent the change since its last line,
OpenTelemetry the running total, which is what each expects. Left out:

- reuse_rate and false_warm_rate: work them out from the counts where you chart them, as
  an average of ratios is not the ratio.
- wait_s_max: the longest wait since the process started, which says nothing about the
  last minute. Waits and the waiting time give the average.

Adding processes up: the counts belong to the process that reports them, so sum them.
With a memory store the session counts (free, leased, ...) are per process too. With a
shared store every process reports the one shared pool: take the maximum, not the sum.

Neither exporter runs unless you start it, and neither is on the borrow path. Neither
raises into your code once it is set up: a failure is logged and the numbers go out later.
"""

from __future__ import annotations

import atexit
import json
import logging
import os
import re
import threading
import weakref
from collections.abc import Callable, Iterable, Mapping
from typing import TYPE_CHECKING

from ._fork import reset_in_forked_child
from .pool import SessionPool

if TYPE_CHECKING:
    from opentelemetry.metrics import CallbackOptions, Meter, Observation

_log = logging.getLogger(__name__)

# pool.metrics()'s name for each count, and CloudWatch's.
_COUNTS = {
    "reused": "Reused",
    "created": "Created",
    "warm_hits": "WarmHits",
    "false_warm": "FalseWarm",
    "saturated": "Saturated",
    "rate_limited": "RateLimited",
    "rejected": "Rejected",
    "waits": "Waits",
    "wait_s_total": "WaitTime",
    "exhausted": "Exhausted",
    "overflow": "Overflow",
    "stale_leases": "StaleLeases",
    "leases_expired": "LeasesExpired",
    "idle_expired": "IdleExpired",
    "keepalive_pings": "KeepalivePings",
    "ping_errors": "PingErrors",
    "prewarmed": "Prewarmed",
    "stopped": "Stopped",
    "stop_errors": "StopErrors",
    "stops_abandoned": "StopsAbandoned",
    "store_errors": "StoreErrors",
    "store_busy": "StoreBusy",
    "housekeeping_errors": "HousekeepingErrors",
}
_STATES = ("free", "draining", "leased", "stopping")  # read from the store
_LEVELS = {  # what they are at the moment they are read, not totals
    **{state: state.capitalize() for state in _STATES},
    "saturation": "Saturation",
    "capacity": "Capacity",
    "waiting": "Waiting",
}
_UNITS = {"wait_s_total": "Seconds", "saturation": "None"}  # everything else is a Count
_METRIC_NAMES = {*_COUNTS.values(), *_LEVELS.values()}

_MAX_DIMENSIONS = 30  # CloudWatch publishes nothing for a larger set
_NAMESPACE = re.compile(r"[0-9A-Za-z._/#: -]{1,255}")  # CloudWatch's own list
_LOCK_WAIT_S = 1.0  # an emit() that cannot get in by then gives up: no deadlock, no pile-up


def _print_line(line: str) -> None:
    # Flushed: with stdout piped, as in a container, an unflushed line waits in the buffer
    # until the process exits.
    print(line, flush=True)


def _printable(text: object, longest: int) -> bool:
    return (
        isinstance(text, str)
        and 0 < len(text) <= longest
        and text.isascii()
        and text.isprintable()
        and not text.isspace()
    )


def _runtime_id(arn: str) -> str:
    """The last part of the ARN, which names the runtime without the account."""
    return arn.rsplit("/", 1)[-1] if "/" in arn else ""


def _levels(pool: SessionPool) -> dict[str, float]:
    """The numbers that are true now. What the store holds is left out if the store
    cannot be read: an outage is when the rest is most wanted."""
    capacity = pool.config.pool.capacity
    levels: dict[str, float] = {"capacity": capacity, "waiting": pool.waiting}
    try:
        state = pool.state()  # None in an outage, which the pool itself logs
    except Exception as error:
        _log.warning("session pool metrics: the store could not be read (%s)", error)
        return levels
    if state is None:
        return levels
    levels.update({name: getattr(state, name) for name in _STATES})
    levels["saturation"] = state.leased / capacity
    return levels


class EmfReporter:
    """Writes the pool's numbers in CloudWatch embedded metric format, one line at a time.

    A line that reaches CloudWatch Logs unchanged becomes metrics there, so on AWS Lambda
    and in a container whose stdout goes to CloudWatch Logs the default (print to stdout)
    is all it takes. Call emit() yourself, for example at the end of each Lambda
    invocation, or start() a thread that does it every minute and stop() it at shutdown.

    dimensions: at most 30 names with their values, on every metric. Left out, the runtime
    is the only one. Every distinct set of values adds 30 metrics, each billed as a custom
    metric: never put a request or session id here.
    """

    def __init__(
        self,
        pool: SessionPool,
        namespace: str = "AgentCoreSessionPool",
        dimensions: Mapping[str, str] | None = None,
        write: Callable[[str], object] = _print_line,
    ) -> None:
        if dimensions is None:
            runtime = _runtime_id(pool.config.runtime.arn)
            dimensions = {"Runtime": runtime} if _printable(runtime, 1024) else {}
        _check(namespace, dimensions)
        self.pool, self.namespace, self.dimensions = pool, namespace, dict(dimensions)
        self._write = write
        self._init_process_state()
        reset_in_forked_child(self)
        if pool in _reported:
            _log.warning(
                "this session pool already has a reporter: each one counts from zero, so "
                "their lines add up to more than happened. Make one reporter and keep it."
            )
        _reported.add(pool)

    def _init_process_state(self) -> None:
        self._sent: dict[str, float] = {}  # each count as of the last line written
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()

    def _reset_after_fork(self) -> None:
        """A forked child counts from zero and has none of the parent's threads; the lock
        may have been held by one of them."""
        self._init_process_state()

    def emit(self) -> bool:
        """Writes one line: the counts since the last line written, and the levels as they
        are now. Never raises. Returns False if nothing was written: the counts then go out
        with the next line. A write that raises after it delivered the line sends those
        counts twice (at least once, never lost)."""
        if not self._lock.acquire(timeout=_LOCK_WAIT_S):
            return False  # another emit() is under way, or this is a signal handler inside one
        try:
            counts = {key: getattr(self.pool.stats, key) for key in _COUNTS}
            line = self._line(counts, _levels(self.pool))
            self._write(line)
            self._sent = counts
            return True
        except Exception:
            _log.exception("session pool metrics could not be written; they go out next time")
            return False
        finally:
            self._lock.release()

    def _line(self, counts: Mapping[str, float], levels: Mapping[str, float]) -> str:
        values: dict[str, float] = {}
        for key, total in counts.items():
            before = self._sent.get(key, 0)
            values[key] = total - before
        values.update(levels)
        document: dict[str, object] = {
            "_aws": {
                "Timestamp": int(self.pool.clock() * 1000),
                "CloudWatchMetrics": [
                    {
                        "Namespace": self.namespace,
                        "Dimensions": [list(self.dimensions)],
                        "Metrics": [
                            {"Name": _name(key), "Unit": _UNITS.get(key, "Count")} for key in values
                        ],
                    }
                ],
            },
            **self.dimensions,
            **{_name(key): value for key, value in values.items()},
        }
        return json.dumps(document, separators=(",", ":"), allow_nan=False)

    def start(self, every_s: float = 60.0) -> EmfReporter:
        """Emits every `every_s` seconds in a background thread until stop(), which also
        runs when the interpreter exits. Threads do not survive a fork: with a prefork
        server, start it in each worker."""
        if every_s <= 0:
            raise ValueError("every_s must be more than 0")
        if self._thread is not None and self._thread.is_alive():
            raise RuntimeError("this reporter is already running")
        self._stop = threading.Event()
        self._thread = threading.Thread(
            target=self._run,
            args=(self._stop, every_s),
            name="agentcore-session-pool-emf",
            daemon=True,
        )
        self._thread.start()
        atexit.register(self.stop)
        return self

    def stop(self, timeout: float = 5.0) -> bool:
        """Ends the thread start() began, after one last line so that nothing that happened
        since the previous one is lost. Returns True once that line is written, False if
        the thread is still running after `timeout` seconds (a write that hangs) or if
        stop() is called from the write itself, which cannot wait for its own thread."""
        thread = self._thread
        if thread is None:
            return True
        self._stop.set()
        if thread is threading.current_thread():
            return False  # the thread ends after this line and writes one more
        thread.join(timeout)
        if thread.is_alive():
            return False
        atexit.unregister(self.stop)
        if self._thread is thread:
            self._thread = None
        return True

    def _run(self, stop: threading.Event, every_s: float) -> None:
        while not stop.wait(every_s):
            self.emit()
        self.emit()


_reported: weakref.WeakSet[SessionPool] = weakref.WeakSet()  # pools with a reporter


def _name(key: str) -> str:
    return _COUNTS.get(key) or _LEVELS[key]


def _check(namespace: str, dimensions: Mapping[str, str]) -> None:
    """CloudWatch drops what breaks these rules without saying so; say so here instead."""
    if (
        not _printable(namespace, 255)
        or not _NAMESPACE.fullmatch(namespace)
        or namespace.startswith((":", "AWS/"))
    ):
        raise ValueError(
            "namespace must be 1 to 255 letters, digits, spaces or . - _ / # :, not start "
            "with a colon, and not start with AWS/ (kept for AWS services)"
        )
    if len(dimensions) > _MAX_DIMENSIONS:
        raise ValueError(f"at most {_MAX_DIMENSIONS} dimensions, got {len(dimensions)}")
    for name, value in dimensions.items():
        if not _printable(name, 250) or name.startswith(":"):
            raise ValueError(
                f"dimension name {name!r} must be 1 to 250 printable ASCII characters "
                "and not start with a colon"
            )
        if name == "_aws" or name in _METRIC_NAMES:
            raise ValueError(f"dimension name {name!r} is taken by the line itself")
        if not _printable(value, 1024):
            raise ValueError(
                f"dimension {name!r} must have a value of 1 to 1024 printable ASCII characters"
            )


# -- OpenTelemetry -----------------------------------------------------------------------

_Attributes = dict[str, str | int | float | bool]
_PREFIX = "agentcore.session_pool."
# Named after OpenTelemetry's database connection pool metrics (db.client.connection.*).
_SESSIONS = _PREFIX + "session.count"
_STATE = _PREFIX + "session.state"


def _key(attributes: _Attributes) -> tuple[tuple[str, object], ...]:
    return tuple(sorted(attributes.items()))


class _Entry:
    """A pool on a meter. `carried` is what an earlier pool under the same attributes had
    counted when it went away, so that the counters go on rising instead of dropping."""

    def __init__(self, pool: SessionPool, attributes: _Attributes, carried: dict[str, float]):
        self.pool = weakref.ref(pool)
        self.attributes = attributes
        self.carried = carried
        self.last = dict(carried)  # each count as last reported


class _Instruments:
    """One set of instruments on one meter, read for every pool registered on it. A meter
    keeps the first instrument of a name and drops later ones, so a second set would be
    lost without a word."""

    def __init__(self, meter: Meter) -> None:
        from opentelemetry.metrics import Observation

        self._observation = Observation
        self._entries: list[_Entry] = []
        self._ended: dict[tuple[tuple[str, object], ...], dict[str, float]] = {}
        self._lock = threading.Lock()
        reset_in_forked_child(self)
        for key in _COUNTS:
            seconds = key == "wait_s_total"
            meter.create_observable_counter(
                _PREFIX + ("wait_time" if seconds else key),
                callbacks=[self._count(key)],
                unit="s" if seconds else "{event}",
            )
        meter.create_observable_up_down_counter(
            _SESSIONS,
            callbacks=[self._sessions],
            unit="{session}",
            description=f"Sessions the pool holds, by {_STATE}",
        )
        meter.create_observable_up_down_counter(
            _PREFIX + "session.max",
            callbacks=[self._each(lambda pool: pool.config.pool.capacity)],
            unit="{session}",
            description="The most sessions the pool will hold at once",
        )
        meter.create_observable_up_down_counter(
            _PREFIX + "session.pending_requests",
            callbacks=[self._each(lambda pool: pool.waiting)],
            unit="{request}",
            description="Callers blocked in acquire() right now",
        )

    def _reset_after_fork(self) -> None:
        self._lock = threading.Lock()  # a collection thread may have held it at the fork

    def add(self, pool: SessionPool, attributes: _Attributes) -> None:
        with self._lock:
            for entry in self._live():
                if entry.pool() is pool:
                    if entry.attributes == attributes:
                        return  # already instrumented
                    raise ValueError("this pool is already instrumented on this meter")
                if entry.attributes == attributes:
                    raise ValueError(
                        "another pool on this meter has the same attributes: give each pool "
                        "its own, e.g. attributes={'pool': 'chat'}"
                    )
            carried = self._ended.pop(_key(attributes), {})
            self._entries.append(_Entry(pool, attributes, carried))

    def _live(self) -> list[_Entry]:
        live = []
        for entry in self._entries:
            if entry.pool() is None:
                self._ended[_key(entry.attributes)] = dict(entry.last)
            else:
                live.append(entry)
        self._entries = live
        return list(live)

    def _registered(self) -> list[tuple[SessionPool, _Entry]]:
        with self._lock:
            pairs = [(entry.pool(), entry) for entry in self._live()]
        return [(pool, entry) for pool, entry in pairs if pool is not None]

    def _each(
        self, read: Callable[[SessionPool], float]
    ) -> Callable[[CallbackOptions], Iterable[Observation]]:
        def callback(_options: CallbackOptions) -> Iterable[Observation]:
            return [
                self._observation(read(pool), dict(entry.attributes))
                for pool, entry in self._registered()
            ]

        return callback

    def _count(self, key: str) -> Callable[[CallbackOptions], Iterable[Observation]]:
        def callback(_options: CallbackOptions) -> Iterable[Observation]:
            observations = []
            for pool, entry in self._registered():
                value = entry.carried.get(key, 0) + getattr(pool.stats, key)
                entry.last[key] = value
                observations.append(self._observation(value, dict(entry.attributes)))
            return observations

        return callback

    def _sessions(self, _options: CallbackOptions) -> Iterable[Observation]:
        # The one read of each pool's store in a collection. A store that cannot be read
        # costs that pool's session counts only.
        observations = []
        for pool, entry in self._registered():
            try:
                state = pool.state()  # None in an outage, which the pool itself logs
            except Exception as error:
                _log.warning("session pool metrics: the store could not be read (%s)", error)
                continue
            if state is None:
                continue
            observations += [
                self._observation(getattr(state, name), {**entry.attributes, _STATE: name})
                for name in _STATES
            ]
        return observations


_instruments: dict[int, tuple[Meter, _Instruments]] = {}
_instruments_lock = threading.Lock()
_default_meter: Meter | None = None


def _new_lock_in_child() -> None:
    global _instruments_lock
    _instruments_lock = threading.Lock()


if hasattr(os, "register_at_fork"):  # not on Windows, which cannot fork
    os.register_at_fork(after_in_child=_new_lock_in_child)


def instrument_opentelemetry(
    pool: SessionPool,
    meter: Meter | None = None,
    attributes: Mapping[str, str | int | float | bool] | None = None,
) -> None:
    """Registers the pool's numbers with OpenTelemetry. Needs the [otel] extra.

    The numbers are read when your metric reader collects, so where they go and how often
    is whatever you set up in the OpenTelemetry SDK. Each collection reads each pool's
    store once; with a shared store that is a network call, which counts against the
    reader's timeout.

    Each count is `agentcore.session_pool.<name>`, `wait_time` (seconds) for wait_s_total.
    Sessions are one instrument, `agentcore.session_pool.session.count`, with an
    `agentcore.session_pool.session.state` attribute: free, draining, leased or stopping.
    Capacity is `session.max`, callers waiting `session.pending_requests`, after
    OpenTelemetry's connection pool metrics. There is no saturation: divide leased by
    max where you chart it.

    meter: yours, or one named after this package from the global provider.
    attributes: on every point. Two pools on one meter need different ones. A pool that
    takes the attributes of one that is gone carries on its counts.

    Prefork servers: call it in each worker after the fork, together with the SDK setup.
    A child counts from zero, which the parent's exporter would read as a counter reset.
    """
    try:
        from opentelemetry import metrics
    except ImportError as error:
        raise ImportError(
            "OpenTelemetry is not installed: pip install 'agentcore-session-pool[otel]'"
        ) from error

    global _default_meter
    with _instruments_lock:
        if meter is None:
            if _default_meter is None:
                from . import __version__

                _default_meter = metrics.get_meter("agentcore_session_pool", __version__)
            meter = _default_meter
        if _STATE in (attributes or {}):
            raise ValueError(f"{_STATE} is set by this library, on the session count")
        known = _instruments.get(id(meter))
        if known is None:
            known = (meter, _Instruments(meter))  # the meter is kept, so its id stays its own
            _instruments[id(meter)] = known
    known[1].add(pool, dict(attributes or {}))
