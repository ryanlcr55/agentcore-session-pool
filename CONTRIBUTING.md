# Contributing

## Setup

The development tools are a [PEP 735](https://peps.python.org/pep-0735/) dependency
group, never installed with the package:

```bash
uv venv --python 3.11
uv pip install -e . --group dev   # or, with pip >= 25.1: pip install -e . --group dev
```

`ruff` and `mypy` are pinned (`ruff==0.17.*`, `mypy==2.4.*`): a new release can add checks
that fail CI without a code change. Upgrade them on purpose, and fix the new findings in
the same change.

## Checks

```bash
ruff check . && ruff format --check .
mypy            # strict; covers src/ and examples/keep-warm/handler.py
pytest --cov    # CI requires 80% coverage
python -m build && twine check --strict dist/*
```

## Test servers

The store tests run against real servers. Without the environment variable, those tests
are skipped. With it set, a server that cannot be reached fails them (CI never passes by
skipping).

| Store | Variable | Start a server |
| --- | --- | --- |
| Redis | `TEST_REDIS_URL` | `docker run -d -p 127.0.0.1:6379:6379 redis:7-alpine` |
| Redis cluster | `TEST_REDIS_CLUSTER_URL` (any node) | see below |
| DynamoDB | `TEST_DYNAMODB_URL` | `docker run -d -p 127.0.0.1:8000:8000 amazon/dynamodb-local -jar DynamoDBLocal.jar -inMemory -sharedDb` |
| PostgreSQL | `TEST_POSTGRES_URL` | `docker run -d -p 127.0.0.1:5432:5432 -e POSTGRES_PASSWORD=test -e POSTGRES_DB=pool postgres:17-alpine` |

```bash
AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_DEFAULT_REGION=us-east-1 \
TEST_REDIS_URL=redis://127.0.0.1:6379/0 \
TEST_REDIS_CLUSTER_URL=redis://127.0.0.1:6380/0 \
TEST_DYNAMODB_URL=http://127.0.0.1:8000 \
TEST_POSTGRES_URL=postgresql://postgres:test@127.0.0.1:5432/pool \
pytest --cov
```

- **DynamoDB Local** accepts any credentials. The tests use dummy ones and never talk to
  AWS. DynamoDB Local never produces transaction conflicts, so conflict handling is
  tested with a fake client.
- **Redis cluster:** a one-node cluster is enough. `TEST_REDIS_CLUSTER_URL` reruns the
  shared store tests through a `RedisCluster` client:

  ```bash
  docker run -d --name redis-cluster -p 6380:6380 redis:7-alpine \
    redis-server --port 6380 --cluster-enabled yes --cluster-announce-ip 127.0.0.1
  docker exec redis-cluster redis-cli -p 6380 cluster addslotsrange 0 16383
  ```

- **Isolation.** Redis tests use a key prefix of their own (`pool-test-<random>`) and
  delete it afterwards; they never run server-wide commands. PostgreSQL tests use a schema
  of their own (`pool_test_<random>`) and drop it. DynamoDB tests create tables named
  `pool-test-<random>`.

## Test layout

- `tests/store_contract.py`: the tests every store must pass. A store's test class
  inherits `StoreContract`.
- `tests/same_as_memory.py`: random operations applied to a shared store and to
  `MemoryStore`, step by step; any difference fails. Run it (and cluster mode) after
  changing a Lua script or SQL statement.
- `tests/redis_worker.py`, `dynamodb_worker.py`, `postgres_worker.py`: child processes for
  the multi-process tests.
- `tests/support.py`: shared fakes (`FakeRuntime`, `Clock`, `make()`).
- `tests/test_examples.py`: the keep-warm Lambda handler.

Known trap: `pytest --cov=agentcore_session_pool._aio` (coverage of a single module) loads
two copies of `asyncio.CancelledError`, and three cancellation tests fail. Use `--cov` or
`--cov=agentcore_session_pool`.

## CI (`.github/workflows/ci.yml`)

| Job | What it runs |
| --- | --- |
| `lint` | `ruff check`, `ruff format --check`, `mypy` on Python 3.11 |
| `test` | `pytest --cov --cov-fail-under=80` on Python 3.11–3.15, with Redis, a one-node Redis cluster, DynamoDB Local and PostgreSQL 17 |
| `lowest` | The same servers, with the lowest versions `pyproject.toml` allows for every direct dependency (`uv --resolution lowest-direct`) |
| `core-only` | Installs the package with no extras and checks that boto3, redis, psycopg and opentelemetry are absent; runs the tests that can run |
| `build` | `python -m build`, `twine check --strict` |
| `terraform` | `terraform fmt -check`, `validate`, and `terraform test` (mocked AWS provider) in `examples/keep-warm` |

## Packaging

The sdist lists its files explicitly with `/`-anchored paths in `pyproject.toml`
(`[tool.hatch.build.targets.sdist]`). hatchling reads `.gitignore` but not
`.git/info/exclude`, so a broad pattern could pick up local, unpublished files. When you
add a documentation page, add it to that list, then check with
`tar tzf dist/*.tar.gz`.

## Platform notes

- From Python 3.12, `tests/test_high_traffic.py`'s fork test emits a Python
  `DeprecationWarning` about calling `os.fork()` in a multi-threaded process.
- Python 3.14 and 3.15 are tested only in CI.
