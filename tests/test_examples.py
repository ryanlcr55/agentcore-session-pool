"""The example Lambda that keeps sessions warm (examples/keep-warm/handler.py)."""

from __future__ import annotations

import importlib.util
import json
import os
import pathlib
import types
import unittest
import uuid
from unittest import mock

from agentcore_session_pool import MemoryStore, StoreUnavailable
from support import FakeRuntime

HANDLER = pathlib.Path(__file__).parent.parent / "examples" / "keep-warm" / "handler.py"
ARN = "arn:aws:bedrock-agentcore:ap-northeast-1:000000000000:runtime/demo"


def load_handler():
    """A fresh copy of the module each time: it keeps its pool between calls."""
    spec = importlib.util.spec_from_file_location("keep_warm_handler", HANDLER)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def environment(min_free=2, **extra):
    config = {
        "runtime": {"arn": ARN, "region": "ap-northeast-1"},
        "pool": {"capacity": 5, "max_new_sessions_per_s": None},
        "keep_warm": {"min_free": min_free, "lead_s": 120},
    }
    return {"POOL_CONFIG": json.dumps(config), "POOL_NAME": "demo", **extra}


def boto_runtime(runtime):
    """Stands in for BotoRuntime: from_config() gives runtime."""
    return types.SimpleNamespace(from_config=lambda *args, **kwargs: runtime)


@unittest.skipUnless(importlib.util.find_spec("botocore"), "the handler needs boto3")
class KeepWarmHandler(unittest.TestCase):
    def setUp(self):
        self.module = load_handler()
        self.runtime, self.store, self.urls = FakeRuntime(), MemoryStore(), []
        self.runtime_args = []

        def runtime(*args, **kwargs):
            self.runtime_args.append((args, kwargs))
            return self.runtime

        def from_url(url, name):
            self.urls.append((url, name))
            return self.store

        boto_runtime = types.SimpleNamespace(from_config=runtime)
        for name, value in [("BotoRuntime", boto_runtime), ("_store", from_url)]:
            patcher = mock.patch.object(self.module, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def call(self, env):
        with mock.patch.dict("os.environ", env, clear=True):
            return self.module.handler({}, None)

    def test_one_call_is_one_tick_that_fills_min_free(self):
        result = self.call(environment(min_free=2, POOL_REDIS_URL="redis://r:6379/0"))
        self.assertEqual((result["free"], result["prewarmed"]), (2, 2))
        self.assertEqual(len(self.runtime.pinged), 2)
        self.assertEqual(self.urls, [("redis://r:6379/0", "demo")])

    def test_the_pool_is_built_once_per_environment(self):
        env = environment(POOL_REDIS_URL="redis://r:6379/0")
        self.call(env)
        result = self.call(env)
        self.assertEqual(len(self.urls), 1)
        self.assertEqual(result["prewarmed"], 2)  # nothing more to start the second time

    def test_a_failed_tick_keeps_the_pool_and_what_redis_missed(self):
        # A pool thrown away would take the returns Redis missed with it: those sessions
        # would be stopped once their leases ran out, and as many new ones started.
        env = environment(POOL_REDIS_URL="redis://r:6379/0")
        down = StoreUnavailable("redis is down")
        registers = iter([True])  # the first goes through, then Redis is gone

        def register_once(*args):
            if next(registers, None) is None:
                raise down
            return MemoryStore.register(self.store, *args)

        with (
            mock.patch.object(self.store, "release", side_effect=down),
            mock.patch.object(self.store, "register", side_effect=register_once),
            self.assertRaises(StoreUnavailable),
        ):
            self.call(env)  # one session started, its return missed; then Redis is gone
        pool = self.module._keeper.pool
        self.assertEqual(len(pool._returns_owed), 1)

        result = self.call(env)

        self.assertIs(self.module._keeper.pool, pool)
        self.assertEqual(len(self.urls), 1)
        self.assertEqual((result["free"], result["leased"], result["led"]), (2, 0, 1))

    def test_a_tick_cut_off_by_the_timeout_holds_up_nobody(self):
        # Lambda ends a call at its timeout: no except clause runs, the lead is kept.
        env = environment(POOL_REDIS_URL="redis://r:6379/0")
        self.call(env)
        fresh = load_handler()  # the next call lands in a new environment
        mock.patch.object(fresh, "BotoRuntime", boto_runtime(self.runtime)).start()
        mock.patch.object(fresh, "_store", lambda url, name: self.store).start()
        self.addCleanup(mock.patch.stopall)
        self.module = fresh

        self.assertEqual(self.call(env)["led"], 1)

    def test_a_keeper_elsewhere_that_leads_is_left_to_it(self):
        self.assertTrue(self.store.lead("a-service-keeper", 0.0, 10.0**12))
        result = self.call(environment(POOL_REDIS_URL="redis://r:6379/0"))
        self.assertEqual((result["led"], result["prewarmed"]), (0, 0))

    def test_stops_are_made_before_the_call_returns(self):
        # Lambda freezes the environment once the handler returns: a stop left to a
        # background thread could wait until the next call, or never run.
        env = environment(POOL_REDIS_URL="redis://r:6379/0")
        self.call(env)
        self.store.flush(0)  # as after a deploy: both are to be stopped
        self.call(env)
        self.assertEqual(len(self.runtime.stopped), 2)

    def test_the_redis_address_may_come_from_secrets_manager(self):
        arn = "arn:aws:secretsmanager:ap-northeast-1:000000000000:secret:pool-redis"
        with mock.patch.object(
            self.module, "_read_secret", return_value="rediss://u:p@r/0"
        ) as read:
            self.call(environment(POOL_REDIS_URL_SECRET_ARN=arn))
        read.assert_called_once_with(arn)
        self.assertEqual(self.urls, [("rediss://u:p@r/0", "demo")])

    def test_aws_calls_give_up_well_within_the_function_timeout(self):
        # boto3 waits 60 s to connect and 60 s per read by default, longer than a tick
        # may take: a hung ping would end the call and leave its leased sessions behind.
        self.call(environment(POOL_REDIS_URL="redis://r:6379/0"))
        (rt,), kwargs = self.runtime_args[0]
        self.assertEqual((rt.arn, rt.region, rt.qualifier), (ARN, "ap-northeast-1", "DEFAULT"))
        config = kwargs["config"]
        attempts = config.retries["max_attempts"]
        self.assertLessEqual(attempts * (config.connect_timeout + config.read_timeout), 30)

    def test_a_failed_tick_after_the_redis_address_changed_starts_afresh(self):
        # A rotated Redis password, say: a failed tick reads the address again.
        self.call(environment(POOL_REDIS_URL="redis://r:6379/0"))
        rotated = environment(POOL_REDIS_URL="redis://new:6379/0")
        with (
            mock.patch.object(self.module.Keeper, "tick", side_effect=RuntimeError("boom")),
            self.assertRaises(RuntimeError),
        ):
            self.call(rotated)
        self.call(rotated)
        self.assertEqual([url for url, _ in self.urls], ["redis://r:6379/0", "redis://new:6379/0"])

    def test_a_failed_tick_fails_the_call(self):
        env = environment(POOL_REDIS_URL="redis://r:6379/0")
        with (
            mock.patch.object(self.module.Keeper, "tick", side_effect=RuntimeError("boom")),
            self.assertRaises(RuntimeError),
        ):
            self.call(env)
        self.call(env)
        self.assertEqual(len(self.urls), 1)  # the same address: the same pool

    def test_without_a_redis_address_it_says_what_is_missing(self):
        with self.assertRaises(ValueError) as caught:
            self.call(environment())
        self.assertIn("POOL_REDIS_URL", str(caught.exception))


@unittest.skipUnless(os.environ.get("TEST_REDIS_URL"), "TEST_REDIS_URL not set")
class KeepWarmHandlerOnRedis(unittest.TestCase):
    """The handler as deployed: a RedisStore, the shared new-session rate limit."""

    def setUp(self):
        import redis

        self.module, self.runtime = load_handler(), FakeRuntime()
        self.name = f"pool-test-{uuid.uuid4().hex[:8]}"
        client = redis.Redis.from_url(os.environ["TEST_REDIS_URL"])
        self.addCleanup(client.close)
        self.addCleanup(
            lambda: [client.delete(k) for k in client.scan_iter(match=f"*{{{self.name}}}*")]
        )
        patcher = mock.patch.object(self.module, "BotoRuntime", boto_runtime(self.runtime))
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_the_sessions_it_keeps_warm_are_lent_to_the_application(self):
        config = {
            "runtime": {"arn": ARN, "region": "ap-northeast-1"},
            "pool": {"capacity": 5},  # the default rate limit, shared through Redis
            "session": {"idle_timeout_s": 900, "max_lifetime_s": 28800},
            "keep_warm": {"min_free": 3, "lead_s": 120},
        }
        env = {
            "POOL_CONFIG": json.dumps(config),
            "POOL_NAME": self.name,
            "POOL_REDIS_URL": os.environ["TEST_REDIS_URL"],
        }
        with mock.patch.dict("os.environ", env, clear=True):
            result = self.module.handler({}, None)
        self.assertEqual((result["free"], result["prewarmed"]), (3, 3))

        from agentcore_session_pool import RedisStore, SessionPool, from_dict

        store = RedisStore.from_url(os.environ["TEST_REDIS_URL"], name=self.name)
        self.addCleanup(store.close)
        app = SessionPool(from_dict(config), FakeRuntime(), store=store, background_threads=0)
        lease = app.acquire()
        self.assertTrue(lease.reused)
        self.assertIn(lease.session_id, self.runtime.pinged)
        app.release(lease)
