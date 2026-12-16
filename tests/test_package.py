"""What a user gets from `pip install agentcore-session-pool`."""

from __future__ import annotations

import subprocess
import sys
from importlib import metadata, resources

import agentcore_session_pool as pkg


def test_version_matches_installed_metadata() -> None:
    assert pkg.__version__ == metadata.version("agentcore-session-pool")


def test_ships_py_typed_marker() -> None:
    assert resources.files(pkg).joinpath("py.typed").is_file()


def test_public_names_resolve() -> None:
    missing = [name for name in pkg.__all__ if not hasattr(pkg, name)]
    assert missing == []


def test_boto3_redis_and_opentelemetry_are_optional() -> None:
    # BotoRuntime, RedisStore and instrument_opentelemetry import them when used, so the
    # core works without the [aws], [redis] and [otel] extras.
    requires = metadata.requires("agentcore-session-pool") or []
    core = [r.lower() for r in requires if "extra ==" not in r]
    assert not any(r.startswith(("boto3", "redis", "opentelemetry")) for r in core)


def test_importing_the_package_loads_neither_boto3_nor_redis() -> None:
    code = "import sys, agentcore_session_pool as p; p.RedisStore; p.BotoRuntime; "
    code += "print(sorted({'boto3', 'redis'} & set(sys.modules)))"
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert out.stdout.strip() == "[]"
