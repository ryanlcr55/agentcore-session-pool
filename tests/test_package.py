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
    # BotoRuntime, RedisStore, DynamoDBStore, PostgresStore and instrument_opentelemetry
    # import them when used, so the core works without the [aws], [redis], [dynamodb],
    # [postgres] and [otel] extras.
    requires = metadata.requires("agentcore-session-pool") or []
    core = [r.lower() for r in requires if "extra ==" not in r]
    assert not any(r.startswith(("boto3", "redis", "opentelemetry", "psycopg")) for r in core)


def test_importing_the_package_loads_no_optional_dependency() -> None:
    code = "import sys, agentcore_session_pool as p; p.RedisStore; p.BotoRuntime; "
    code += "p.DynamoDBStore; p.PostgresStore; "
    optional = "{'boto3', 'botocore', 'redis', 'psycopg', 'psycopg_pool'}"
    code += f"print(sorted({optional} & set(sys.modules)))"
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert out.stdout.strip() == "[]"


def test_the_dynamodb_extra_brings_boto3() -> None:
    requires = metadata.requires("agentcore-session-pool") or []
    dynamodb = [r.lower() for r in requires if "extra == 'dynamodb'" in r]
    # 1.45: botocore's standard retry waits at most 25 ms for DynamoDB, which
    # docs/stores/dynamodb.md and DynamoDBStore.from_table promise (checked in
    # botocore/retries/standard.py).
    assert any(r.startswith("boto3>=1.45") for r in dynamodb), requires


def test_the_postgres_extra_leaves_libpq_to_the_application() -> None:
    # A library depends on psycopg alone: the application picks psycopg[binary], psycopg[c]
    # or a system libpq (psycopg's installation docs). drain() came in psycopg-pool 3.3.
    requires = metadata.requires("agentcore-session-pool") or []
    postgres = [r.lower().split(";")[0].strip() for r in requires if "extra == 'postgres'" in r]
    assert sorted(postgres) == ["psycopg-pool>=3.3", "psycopg>=3.2"], requires


def test_every_error_derives_from_one_base() -> None:
    errors = (pkg.ConfigError, pkg.PoolExhausted, pkg.StoreUnavailable, pkg.StoreBusy)
    assert all(issubclass(error, pkg.SessionPoolError) for error in errors)
    assert issubclass(pkg.ConfigError, ValueError)
    assert issubclass(pkg.StoreBusy, pkg.StoreUnavailable)


def test_a_store_of_your_own_finds_its_types_in_stores() -> None:
    from agentcore_session_pool import stores

    wanted = {"Grant", "Lease", "PoolState", "ReapResult", "ReleaseResult", "SessionStore"}
    assert wanted <= set(stores.__all__)
    assert not {"SessionRecord", "FREE", "LEASED", "STOPPING"} & set(stores.__all__)
