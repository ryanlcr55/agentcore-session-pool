"""Session pool for stateless agents on Amazon Bedrock AgentCore Runtime."""

from .borrow import Borrowed, SessionContext
from .config import Config, from_dict, load_config
from .errors import ConfigError, PoolExhausted, SessionPoolError
from .keeper import Keeper
from .metrics import Stats
from .pool import SessionPool, new_session_id
from .runtime import BotoRuntime, RuntimeClient
from .stores import (
    DynamoDBStore,
    Lease,
    MemoryStore,
    PoolState,
    PostgresStore,
    RedisStore,
    SessionStore,
    StoreBusy,
    StoreUnavailable,
)

__version__ = "0.1.0"

__all__ = [
    "Borrowed",
    "BotoRuntime",
    "Config",
    "ConfigError",
    "DynamoDBStore",
    "Keeper",
    "Lease",
    "MemoryStore",
    "PoolExhausted",
    "PoolState",
    "PostgresStore",
    "RedisStore",
    "RuntimeClient",
    "SessionContext",
    "SessionPool",
    "SessionPoolError",
    "SessionStore",
    "Stats",
    "StoreBusy",
    "StoreUnavailable",
    "__version__",
    "from_dict",
    "load_config",
    "new_session_id",
]
