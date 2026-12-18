"""The items of a DynamoDBStore table: how they are keyed, named and read back."""

from __future__ import annotations

import math
import re
import struct
from dataclasses import dataclass
from typing import Any

from .base import Lease

STATE_FREE, STATE_AGED, STATE_LEASED, STATE_STOPPING = "F", "A", "L", "S"
SESSION = "s#"

NAMES = {
    "#p": "pool",
    "#sk": "sk",
    "#sa": "state_at",
    "#c": "created",
    "#u": "used",
    "#t": "tok",
    "#d": "doomed",
    "#o": "owner",
    "#h": "held",
    "#nx": "next",
    "#sq": "seq",
    "#ld": "leader",
    "#le": "lead_ends",
}
BUSY_CODES = frozenset(
    {
        "ProvisionedThroughputExceededException",
        "ThrottlingException",
        "RequestLimitExceeded",
        "TransactionConflictException",
        "TransactionInProgressException",
    }
)
BUSY_REASONS = frozenset({"ThrottlingError", "ProvisionedThroughputExceeded"})
SERVER_DOWN = frozenset({"InternalServerError", "ServiceUnavailable"})


def time_key(t: float) -> str:
    """16 hex digits whose text order is the order of the floats; -0.0 is 0.0."""
    (bits,) = struct.unpack(">Q", struct.pack(">d", t + 0.0))
    bits = bits ^ 0xFFFF_FFFF_FFFF_FFFF if bits >> 63 else bits | 1 << 63
    return f"{bits:016x}"


def key_time(text: str) -> float:
    bits = int(text, 16)
    bits = bits ^ 1 << 63 if bits >> 63 else bits ^ 0xFFFF_FFFF_FFFF_FFFF
    (t,) = struct.unpack(">d", struct.pack(">Q", bits))
    return float(t)


def just_after(t: float) -> float:
    return math.nextafter(t, math.inf)


def string(text: str) -> dict[str, str]:
    return {"S": text}


def number(value: float | int) -> dict[str, str]:
    return {"N": repr(float(value)) if isinstance(value, float) else str(value)}


def error_code(error: BaseException) -> str:
    response = getattr(error, "response", None)
    return str(response.get("Error", {}).get("Code", "")) if isinstance(response, dict) else ""


def http_status(error: BaseException) -> int:
    response = getattr(error, "response", None)
    if not isinstance(response, dict):
        return 0
    return int(response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0))


def holds(raw: dict[str, Any], lease: Lease) -> bool:
    """Whether an item as read is still lent on that lease."""
    return raw["state_at"]["S"].startswith(STATE_LEASED) and int(raw["tok"]["N"]) == lease.token


def attribute_names(*expressions: str) -> dict[str, str]:
    """The attribute names these expressions use: DynamoDB refuses any others."""
    used = set(re.findall(r"#\w+", " ".join(expressions)))
    return {alias: name for alias, name in NAMES.items() if alias in used}


@dataclass(frozen=True)
class Item:
    """A session as one read found it."""

    session_id: str
    state_at: str
    created: str  # the number as DynamoDB sent it back
    used: str
    token: str

    @classmethod
    def of(cls, raw: dict[str, Any]) -> Item:
        return cls(
            raw["sk"]["S"][len(SESSION) :],
            raw["state_at"]["S"],
            raw["created"]["N"],
            raw["used"]["N"],
            raw["tok"]["N"],
        )
