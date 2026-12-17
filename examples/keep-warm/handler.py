"""AWS Lambda handler: one Keeper tick per call. main.tf next to it runs it on a schedule.

Keeps sessions warm in a pool that other processes share through Redis: every tick
pings the idle sessions about to time out and starts new ones until keep_warm.min_free
are lendable. When the schedule stops calling it, the sessions idle out by themselves.

Environment (main.tf sets all of it):
    POOL_CONFIG                 the application's configuration as JSON (runtime, pool,
                                session) with the keep_warm section to apply
    POOL_NAME                   the RedisStore name the application uses
    POOL_REDIS_URL              the Redis address, or instead:
    POOL_REDIS_URL_SECRET_ARN   a Secrets Manager secret holding it (with a password)

Package it with its dependencies, built for the function's platform (here arm64 and
Python 3.13, main.tf's defaults; about 23 MB):
    pip install --target build --platform manylinux2014_aarch64 --python-version 3.13 \
        --only-binary=:all: "agentcore-session-pool[aws,redis]"
    cp handler.py build/ && (cd build && zip -qr ../keep-warm.zip .)
and set lambda_zip = "keep-warm.zip". Before the package is on PyPI, name the wheel
instead: "dist/<wheel>.whl[aws,redis]".
"""

from __future__ import annotations

import contextlib
import json
import os
from typing import Any

from botocore.config import Config

from agentcore_session_pool import BotoRuntime, Keeper, RedisStore, SessionPool, from_dict

# Each AWS call gives up within 2 x (3 + 10) s, well inside the function's timeout:
# a ping that hangs must fail that session, not end the tick. A cold ping takes ~2 s.
AWS_CALLS = Config(
    connect_timeout=3, read_timeout=10, retries={"mode": "standard", "max_attempts": 2}
)

_pool: SessionPool | None = None  # kept for the next call in the same environment


def handler(event: object, context: object) -> dict[str, float]:
    global _pool
    pool = _pool if _pool is not None else _build_pool(os.environ)
    try:
        Keeper(pool).tick()
    except Exception:
        # Fail the call (alarm on Errors) and start afresh next time: the Redis
        # address in the secret may have changed, e.g. a rotated password.
        _pool = None
        with contextlib.suppress(Exception):  # the tick's own error is the one to report
            getattr(pool.store, "close", lambda: None)()
        raise
    _pool = pool
    return pool.snapshot()


def _build_pool(env: Any) -> SessionPool:
    config = from_dict(json.loads(env["POOL_CONFIG"]))
    rt = config.runtime
    runtime = BotoRuntime(rt.arn, rt.region, rt.qualifier, config=AWS_CALLS)
    store = _store(_redis_url(env), env["POOL_NAME"])
    # Lambda freezes the environment as soon as the handler returns, so nothing may be
    # left to a background thread: with 0, stops are made within the tick.
    return SessionPool(config, runtime, store=store, background_threads=0)


def _redis_url(env: Any) -> str:
    if url := env.get("POOL_REDIS_URL"):
        return str(url)
    if arn := env.get("POOL_REDIS_URL_SECRET_ARN"):
        return _read_secret(arn)
    raise ValueError("set POOL_REDIS_URL or POOL_REDIS_URL_SECRET_ARN")


def _read_secret(arn: str) -> str:
    import boto3

    return str(boto3.client("secretsmanager").get_secret_value(SecretId=arn)["SecretString"])


def _store(url: str, name: str) -> RedisStore:
    return RedisStore.from_url(url, name)
