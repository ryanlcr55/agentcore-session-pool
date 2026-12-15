"""What a user gets from `pip install agentcore-session-pool`."""

from __future__ import annotations

from importlib import metadata, resources

import agentcore_session_pool as pkg


def test_version_matches_installed_metadata() -> None:
    assert pkg.__version__ == metadata.version("agentcore-session-pool")


def test_ships_py_typed_marker() -> None:
    assert resources.files(pkg).joinpath("py.typed").is_file()


def test_public_names_resolve() -> None:
    missing = [name for name in pkg.__all__ if not hasattr(pkg, name)]
    assert missing == []


def test_boto3_is_optional() -> None:
    # BotoRuntime imports boto3 lazily, so the core works without the [aws] extra.
    requires = metadata.requires("agentcore-session-pool") or []
    core = [r for r in requires if "extra ==" not in r]
    assert not any(r.lower().startswith("boto3") for r in core)
