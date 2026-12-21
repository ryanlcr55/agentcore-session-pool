"""One process of several, for test_redis_store: all it shares with the others is Redis.

    python redis_worker.py MODE URL PREFIX NAME FOLDER [ARGS...]

Says it is ready by creating a file in FOLDER, waits for the file "go" there so that all
the workers run at the same time, and prints its result as one line of JSON.
"""

from __future__ import annotations

import json
import os
import sys
import time

from agentcore_session_pool import Keeper, SessionPool, from_dict
from agentcore_session_pool.stores.redis import RedisStore

ANY = float("-inf")


class Runtime:
    """Enough of a runtime for a pool that only borrows."""

    def get_lifecycle(self):
        return 900.0, 28800.0

    def ping(self, session_id):
        time.sleep(0.01)  # long enough for keepers to overlap
        return False

    def stop(self, session_id):
        return None


def borrow(store, folder, rounds):
    """Borrow and return, over and over. While it holds a session it keeps a file named
    after it, which only one process can create: a second holder is caught there, and
    again when its lease turns out to have been given to someone else."""
    borrowed = shared = stale = 0
    for _ in range(int(rounds)):
        lease = store.acquire(f"pid-{os.getpid()}", time.time(), 30.0, ANY, ANY)
        if lease is None:
            continue
        borrowed += 1
        mark = os.path.join(folder, f"in-use-{lease.session_id}")
        try:
            os.close(os.open(mark, os.O_CREAT | os.O_EXCL))
        except FileExistsError:
            shared += 1
        else:
            time.sleep(0.001)
            os.unlink(mark)
        stale += store.release(lease, time.time()) != "freed"
    return {"borrowed": borrowed, "shared": shared, "stale": stale}


def grants(store, folder, seconds, every, at_once):
    """Take every new-session grant it can get for a while."""
    every, slots = float(every), []
    until = time.monotonic() + float(seconds)
    while time.monotonic() < until:
        grant = store.take_grant(time.time(), every, (int(at_once) - 1) * every)
        if grant is not None:
            slots.append(grant.slot)
    return {"slots": slots}


def crash(store, folder, lease_ttl_s):
    """Borrow through a pool and die without returning."""
    config = from_dict(
        {
            "pool": {
                "capacity": 2,
                "lease_ttl_s": float(lease_ttl_s),
                "max_new_sessions_per_s": None,
            }
        }
    )
    lease = SessionPool(config, Runtime(), store=store, background_threads=0).acquire()
    print(json.dumps({"session": lease.session_id, "token": lease.token}), flush=True)
    os._exit(0)  # no cleanup of any kind: the lease is simply never given back


def keep(store, folder, seconds, min_free):
    """Run a keeper, as every process of a service may, for a while; then stop it."""
    config = from_dict(
        {
            "pool": {"capacity": 20, "max_new_sessions_per_s": None},
            "keep_warm": {"min_free": int(min_free)},
        }
    )
    pool = SessionPool(config, Runtime(), store=store, background_threads=0)
    keeper = Keeper(pool, lead_ttl_s=1.0)
    keeper.start(tick_s=0.05)
    time.sleep(float(seconds))
    stopped = keeper.stop(timeout=5)
    return {"prewarmed": pool.stats.prewarmed, "stopped": stopped}


def main(mode, url, prefix, name, folder, *args):
    store = RedisStore.from_url(url, name=name, prefix=prefix, timeout_s=5.0)
    os.close(os.open(os.path.join(folder, f"ready-{os.getpid()}"), os.O_CREAT | os.O_EXCL))
    while not os.path.exists(os.path.join(folder, "go")):
        time.sleep(0.001)
    modes = {"borrow": borrow, "grants": grants, "crash": crash, "keep": keep}
    print(json.dumps(modes[mode](store, folder, *args)))


if __name__ == "__main__":
    main(*sys.argv[1:])
