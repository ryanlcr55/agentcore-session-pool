"""The exceptions this package raises: every one derives from SessionPoolError."""

from __future__ import annotations


class SessionPoolError(Exception):
    """Base class of every error this package raises on purpose."""


class ConfigError(SessionPoolError, ValueError):
    """A configuration value is missing, of the wrong type, or out of range."""


class PoolExhausted(SessionPoolError):
    """No session could be had within acquire_timeout_s (or too many callers were waiting)."""


class StoreUnavailable(SessionPoolError):
    """The backing store can't be reached. The pool falls back to a fresh session."""


class StoreBusy(StoreUnavailable):
    """The store is up but could not take this call in time: all connections in use,
    throttled. The pool is loaded, not cut off, so a borrow keeps waiting under the
    pool's own rules instead of falling back to a fresh session. Elsewhere it is
    handled as StoreUnavailable."""
