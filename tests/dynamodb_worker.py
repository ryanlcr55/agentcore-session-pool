"""One process of several, for test_dynamodb_store: all it shares with the others is a
DynamoDB table. The work is redis_worker's; only the store differs.

    python dynamodb_worker.py MODE URL TABLE NAME FOLDER [ARGS...]
"""

from __future__ import annotations

import json
import os
import sys
import time

from agentcore_session_pool.stores.dynamodb import DynamoDBStore
from redis_worker import borrow, crash, grants, keep


def main(mode, url, table, name, folder, *args):
    store = DynamoDBStore.from_table(
        table, name=name, endpoint_url=url, region="us-east-1", timeout_s=5.0
    )
    os.close(os.open(os.path.join(folder, f"ready-{os.getpid()}"), os.O_CREAT | os.O_EXCL))
    while not os.path.exists(os.path.join(folder, "go")):
        time.sleep(0.001)
    modes = {"borrow": borrow, "grants": grants, "crash": crash, "keep": keep}
    print(json.dumps(modes[mode](store, folder, *args)))


if __name__ == "__main__":
    main(*sys.argv[1:])
