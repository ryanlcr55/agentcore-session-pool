"""One process of several, for test_postgres_store: all it shares with the others is a
PostgreSQL database. The work is redis_worker's, plus registering against capacity.

    python postgres_worker.py MODE URL SCHEMA NAME FOLDER [ARGS...]
"""

from __future__ import annotations

import json
import os
import sys
import time

from agentcore_session_pool.stores.postgres import PostgresStore
from redis_worker import borrow, crash, grants, keep


def register(store, folder, rounds, capacity):
    """Register new sessions and retire them again, as fast as it can: the count of
    sessions held must never pass capacity, whoever registers."""
    won = most = 0
    for step in range(int(rounds)):
        lease = store.register(f"{os.getpid()}-{step}", "w", time.time(), 30.0, int(capacity))
        if lease is None:
            continue
        won += 1
        most = max(most, store.state(float("-inf"), float("-inf")).total)
        store.release(lease, time.time(), retire=True)
        store.stopped(lease.session_id)
    return {"won": won, "most": most}


def main(mode, url, schema, name, folder, *args):
    store = PostgresStore.from_url(url, name=name, schema=schema, timeout_s=5.0)
    os.close(os.open(os.path.join(folder, f"ready-{os.getpid()}"), os.O_CREAT | os.O_EXCL))
    while not os.path.exists(os.path.join(folder, "go")):
        time.sleep(0.001)
    modes = {"borrow": borrow, "grants": grants, "crash": crash, "keep": keep}
    modes["register"] = register
    print(json.dumps(modes[mode](store, folder, *args)), flush=True)
    if mode != "crash":
        store.close()


if __name__ == "__main__":
    main(*sys.argv[1:])
