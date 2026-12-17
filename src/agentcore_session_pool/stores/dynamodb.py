"""DynamoDB store: one pool of sessions for every process on the same table and pool name.

Each change to a session is one conditional write: it happens only if the session is
still as the caller read it, so two callers can never both lend it. A change that also
moves the count of sessions held (register, stopped, and reap forgetting one) is a
transaction of the session's item and the count. Every read that decides something is
strongly consistent.

One table holds any number of pools. Partition key `pool` = "<prefix>#<name>", sort key
`sk`, and a local secondary index `by_state` on `state_at`:

    sk "s#<session>"  state_at  a state letter, then a time
                                F  free: lendable, by last use (the latest is lent first)
                                A  free, but a borrow found it too old: by last use
                                L  lent: by when the lease runs out
                                S  on its way out: by the last attempt to stop it
                      created   when its microVM was made
                      used      its last use
                      tok       the fencing token of its current or last lease
                      doomed    present on a lent session to retire when it comes back
                      owner     who holds the lease
    sk "count"        held      sessions held, those being stopped included: capacity
    sk "schedule"     next, seq the schedule of new sessions (limits.Schedule's rules)
    sk "lead"         leader, lead_ends   the keeper that leads, and until when

The time in state_at is the float's IEEE 754 bits, turned so that text order is number
order, as 16 hex digits: exact, and a cutoff is one key range. Times kept as numbers are
repr(float), which DynamoDB keeps digit for digit.

The schedule, the count and the lead are three items, not one: a plain write to an item
that a transaction is writing fails, so the schedule taken before every new session
would otherwise collide with the registration that follows it in other processes.

There is no clock but the callers': a condition cannot read the time. Machines whose
clocks differ by d seconds let d x rate extra new sessions through at one instant, and
hand the keepers' lead over d seconds early or late. A clock d seconds fast also
writes the schedule d seconds ahead, holding new sessions back elsewhere for up to
d seconds (at most _AHEAD_S). On AWS, Amazon Time Sync keeps
clocks within about a millisecond.

All of a pool lives under one partition key (an index local to it is what makes its
reads strongly consistent), and one partition key serves at most 1,000 write units and
3,000 read units a second: about 160 borrows and returns a second per pool name.

A request that got no reply is sent again by botocore. A registration sent again gets
the lease it already made (ClientRequestToken). A stop reported twice, or a session
forgotten twice, changes the count once: the second finds the item gone. A borrow sent
again lends one session for nobody; it is stopped when that lease runs out.
"""

from __future__ import annotations

import functools
import hashlib
import math
import os
import random
import secrets
import time
from collections.abc import Callable, Iterator
from typing import Any, Concatenate, ParamSpec, TypeVar

from ..limits import Grant
from ._dynamodb_items import (
    _BUSY,
    _BUSY_REASONS,
    _SERVER_DOWN,
    _SESSION,
    AGED,
    FREE,
    LEASED,
    STOPPING,
    _after,
    _code,
    _holds,
    _Item,
    _key,
    _n,
    _names,
    _s,
    _status,
    _unkey,
)
from .base import Lease, PoolState, ReapResult, ReleaseResult, StoreBusy, StoreUnavailable

_PREFIX = "agentcore-session-pool"
INDEX = "by_state"
_monotonic = time.monotonic  # what "try again in a moment" is timed by
_sleep = time.sleep

_COUNT, _SCHEDULE, _LEAD = "count", "schedule", "lead"
_ROUNDS = 3  # looks at the free sessions before a borrow that keeps losing gives up
_LOSSES = 64  # races lost to other borrowers before a borrow gives up
_SCHEDULE_ROUNDS = 10  # changes to the schedule by others before a grant gives up
_CONFLICTS = 8  # tries of a transaction that collides with another (real DynamoDB
_BACKOFF_S = 0.002  # cancels it), waiting up to 2, 4 .. 128 ms between: 254 ms in all
_ANSWERS = frozenset({"None", "ConditionalCheckFailed", "TransactionConflict"})
_FIRST_PAGE = 8  # a borrow nearly always takes the first one
_PAGE: int | None = None  # items per page otherwise; None: as many as fit in 1 MB
_ROUNDING_S = 1e-9  # as limits.Schedule
# The next slot lies ahead of now by the burst, one interval, and one more interval for
# every booking still waiting: 60 s of those would be 1,200 processes waiting at 20 a
# second. A slot further ahead was set by a clock running fast, which would otherwise
# stop new sessions everywhere else for as long as it is ahead; it is taken as now.
_AHEAD_S = 60.0

P = ParamSpec("P")
R = TypeVar("R")


def _guarded(
    method: Callable[Concatenate[DynamoDBStore, P], R],
) -> Callable[Concatenate[DynamoDBStore, P], R]:
    """One SessionStore call: botocore's errors leave it as StoreUnavailable or StoreBusy."""

    @functools.wraps(method)
    def call(store: DynamoDBStore, /, *args: P.args, **kwargs: P.kwargs) -> R:
        store._before()
        try:
            result = method(store, *args, **kwargs)
        except StoreBusy:  # raised here, not by botocore: still an answer, so no pause
            store._try_again_at = None
            raise
        except store._errors as error:
            raise store._failed(error) from error
        store._try_again_at = None
        return result

    return call


class DynamoDBStore:
    shared = True

    def __init__(
        self,
        client: Any,
        table: str,
        name: str = "default",
        *,
        prefix: str = _PREFIX,
        retry_after_s: float = 1.0,
    ) -> None:
        """client: a boto3 DynamoDB client (boto3.client("dynamodb")). Give it short
        timeouts and at most one retry: left to its defaults it waits 60 seconds for an
        answer. from_table() makes one that gives up quickly.
        table: made by create_table(), or the Terraform in the README.
        name: the pool. Processes with the same name on the same table share its
        sessions, so use one name per runtime endpoint.
        retry_after_s: after DynamoDB could not be reached, fail every call at once for
        this long, then let one call try again while the rest still fail at once."""
        import botocore.exceptions as errors

        if "#" in prefix:
            raise ValueError("prefix can't contain #: it separates the prefix from the name")
        self._client = client
        self._table = table
        self._pool = f"{prefix}#{name}"
        self._retry_after_s = retry_after_s
        self._try_again_at: float | None = None  # set while DynamoDB is unreachable
        self._unreachable_because = ""
        self._errors = (errors.BotoCoreError, errors.ClientError)
        self._unreachable = (errors.ConnectionError, errors.HTTPClientError)
        self._make_client: Callable[[], Any] | None = None
        self._pid = os.getpid()

    @classmethod
    def from_table(
        cls,
        table: str,
        name: str = "default",
        *,
        region: str | None = None,
        endpoint_url: str | None = None,
        session: Any = None,
        timeout_s: float = 0.5,
        max_connections: int = 100,
        prefix: str = _PREFIX,
        retry_after_s: float = 1.0,
    ) -> DynamoDBStore:
        """A store with a client of its own, e.g. from_table("agentcore-pool", "my-agent").
        timeout_s is for connecting and for each answer. A call that fails is sent once
        more (with botocore 1.45 or later after at most 25 ms; a throttled one after up
        to a second); after that the
        store counts as unreachable.
        session: a boto3 Session to make the client from (a profile, credentials).
        max_connections: HTTP connections kept open for reuse. botocore never makes a
        call wait for one: past the limit it opens another and closes it afterwards, so
        a return never queues behind borrows and needs no client of its own.
        A process forked from this one (gunicorn --preload) makes a client of its own
        on its first call."""
        import boto3
        from botocore.config import Config

        config = Config(
            connect_timeout=timeout_s,
            read_timeout=timeout_s,
            retries={"total_max_attempts": 2, "mode": "standard"},
            max_pool_connections=max_connections,
        )

        def make() -> Any:
            maker = session if session is not None else boto3.session.Session()
            return maker.client(
                "dynamodb", region_name=region, endpoint_url=endpoint_url, config=config
            )

        store = cls(make(), table, name, prefix=prefix, retry_after_s=retry_after_s)
        store._make_client = make
        return store

    @staticmethod
    def create_table(client: Any, table: str) -> None:
        """Make a table the store can use (on-demand capacity) and wait until it is ready:
        for tests and a quick start. The README has the same table in Terraform."""
        strings = ("pool", "sk", "state_at")
        client.create_table(
            TableName=table,
            BillingMode="PAY_PER_REQUEST",
            AttributeDefinitions=[{"AttributeName": a, "AttributeType": "S"} for a in strings],
            KeySchema=[
                {"AttributeName": "pool", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"},
            ],
            LocalSecondaryIndexes=[
                {
                    "IndexName": INDEX,
                    "KeySchema": [
                        {"AttributeName": "pool", "KeyType": "HASH"},
                        {"AttributeName": "state_at", "KeyType": "RANGE"},
                    ],
                    "Projection": {"ProjectionType": "ALL"},
                }
            ],
        )
        client.get_waiter("table_exists").wait(
            TableName=table, WaiterConfig={"Delay": 1, "MaxAttempts": 60}
        )

    def close(self) -> None:
        """Close the client's connections: for a store made by from_table."""
        self._client.close()

    # -- calls and their errors -----------------------------------------
    def _before(self) -> None:
        if self._make_client is not None and os.getpid() != self._pid:
            self._pid = os.getpid()  # forked: the parent's connections are not ours
            self._client = self._make_client()
        try_again_at = self._try_again_at
        if try_again_at is not None:  # unreachable when last tried
            now = _monotonic()
            if now < try_again_at:
                raise StoreUnavailable(f"dynamodb, a moment ago: {self._unreachable_because}")
            # This call finds out. Until it has its answer, the others still fail at once.
            self._try_again_at = now + self._retry_after_s

    def _failed(self, error: BaseException) -> StoreUnavailable:
        code = _code(error)
        if code in _BUSY:  # up, and answering: the pool waits as if it were full
            self._try_again_at = None
            return StoreBusy(f"dynamodb: {error}")
        gone = isinstance(error, self._unreachable) or code in _SERVER_DOWN or _status(error) >= 500
        self._unreachable_because = str(error)
        self._try_again_at = _monotonic() + self._retry_after_s if gone else None
        return StoreUnavailable(f"dynamodb: {error}")

    def _at(self, sk: str) -> dict[str, Any]:
        return {"pool": _s(self._pool), "sk": _s(sk)}

    def _update(
        self,
        sk: str,
        update: str,
        condition: str,
        values: dict[str, Any] | None = None,
        *,
        old: bool = False,
    ) -> tuple[bool, dict[str, Any] | None]:
        """(done, the item as it was if the condition failed and old is set)."""
        request: dict[str, Any] = {
            "TableName": self._table,
            "Key": self._at(sk),
            "UpdateExpression": update,
            "ConditionExpression": condition,
            "ExpressionAttributeNames": _names(update, condition),
        }
        if values:
            request["ExpressionAttributeValues"] = values
        if old:
            request["ReturnValuesOnConditionCheckFailure"] = "ALL_OLD"
        try:
            self._client.update_item(**request)
        except self._errors as error:
            if _code(error) != "ConditionalCheckFailedException":
                raise
            return False, getattr(error, "response", {}).get("Item")
        return True, None

    def _transact(self, actions: list[dict[str, Any]], token: str | None = None) -> bool:
        """True if done, False if a condition failed. A collision with another
        transaction is tried again a few times, then reported as StoreBusy."""
        items = [
            {kind: self._complete(body)} for action in actions for kind, body in action.items()
        ]
        conflict: BaseException | None = None
        for attempt in range(_CONFLICTS):
            request: dict[str, Any] = {"TransactItems": items}
            if token is not None:  # botocore sends the same one again on its retry
                request["ClientRequestToken"] = f"{token}-{attempt}"
            try:
                self._client.transact_write_items(**request)
                return True
            except self._errors as error:
                if _code(error) != "TransactionCanceledException":
                    raise
                reasons = {
                    r.get("Code", "None") for r in error.response.get("CancellationReasons", [])
                }
                if reasons & _BUSY_REASONS:
                    raise StoreBusy(f"dynamodb: {error}") from error
                if reasons - _ANSWERS:  # e.g. ValidationError: not "the pool is full"
                    raise
                if "TransactionConflict" not in reasons:
                    return False
                conflict = error
                if attempt + 1 < _CONFLICTS:  # full jitter
                    _sleep(random.uniform(0, _BACKOFF_S * 2**attempt))
        raise StoreBusy(f"dynamodb: transaction kept colliding: {conflict}") from conflict

    def _complete(self, body: dict[str, Any]) -> dict[str, Any]:
        """A transaction's action with its table and the attribute names it uses."""
        names = _names(body.get("ConditionExpression", ""), body.get("UpdateExpression", ""))
        return {**body, "TableName": self._table} | (
            {"ExpressionAttributeNames": names} if names else {}
        )

    def _query(
        self,
        state: str,
        low: float = -math.inf,
        high: float = math.inf,
        *,
        newest_first: bool = False,
        page: int | None = None,
    ) -> Iterator[_Item]:
        """Sessions in that state whose time is in [low, high], in order of that time."""
        condition = "#p = :p AND #sa BETWEEN :low AND :high"
        request: dict[str, Any] = {
            "TableName": self._table,
            "IndexName": INDEX,
            "ConsistentRead": True,
            "KeyConditionExpression": condition,
            "ExpressionAttributeNames": _names(condition),
            "ExpressionAttributeValues": {
                ":p": _s(self._pool),
                ":low": _s(state + _key(low)),
                ":high": _s(state + _key(high)),
            },
            "ScanIndexForward": not newest_first,
        }
        if page or _PAGE:
            request["Limit"] = page or _PAGE
        while True:
            answer = self._client.query(**request)
            for raw in answer.get("Items", []):
                yield _Item.of(raw)
            if "LastEvaluatedKey" not in answer:
                return
            request["ExclusiveStartKey"] = answer["LastEvaluatedKey"]

    # -- changes to one session -----------------------------------------
    def _shift(
        self, item: _Item, state_at: str, used: float | None = None, *, age: bool = False
    ) -> bool:
        """Move a session to another state, if it is still as read (and, with age, still
        of the age read). Leaving a lease also drops its doom."""
        update = "SET #sa = :to" + (", #u = :used" if used is not None else "") + " REMOVE #d"
        condition = "#sa = :seen AND #t = :tok" + (" AND #c = :created" if age else "")
        values = {":to": _s(state_at), ":seen": _s(item.state_at), ":tok": {"N": item.token}}
        if used is not None:
            values[":used"] = _n(used)
        if age:
            values[":created"] = {"N": item.created}
        return self._update(_SESSION + item.session_id, update, condition, values)[0]

    def _lease(self, item: _Item, owner: str, expires: float) -> Lease | None:
        token = secrets.randbits(63)
        done, _ = self._update(
            _SESSION + item.session_id,
            "SET #sa = :to, #t = :new, #o = :owner",
            "#sa = :seen AND #t = :tok AND #c = :created",
            {
                ":to": _s(LEASED + _key(expires)),
                ":new": _n(token),
                ":owner": _s(owner),
                ":seen": _s(item.state_at),
                ":tok": {"N": item.token},
                ":created": {"N": item.created},
            },
        )
        return Lease(item.session_id, token, owner, expires, True) if done else None

    def _forget(self, item: _Item) -> bool:
        """Delete a session that is still as read, and free its slot."""
        delete = {
            "Delete": {
                "Key": self._at(_SESSION + item.session_id),
                "ConditionExpression": "#sa = :seen AND #t = :tok",
                "ExpressionAttributeValues": {
                    ":seen": _s(item.state_at),
                    ":tok": {"N": item.token},
                },
            }
        }
        return self._transact([delete, self._count_less()])

    def _count_less(self) -> dict[str, Any]:
        return {
            "Update": {
                "Key": self._at(_COUNT),
                # if_not_exists: a stop reported before any session was registered must
                # be refused by its own condition, not by a count that is not there yet
                "UpdateExpression": "SET #h = if_not_exists(#h, :zero) - :one",
                "ExpressionAttributeValues": {":zero": _n(0), ":one": _n(1)},
            }
        }

    # -- contract -------------------------------------------------------
    @_guarded
    def acquire(
        self, owner: str, now: float, lease_ttl_s: float, idle_cutoff: float, age_cutoff: float
    ) -> Lease | None:
        expires, losses = now + lease_ttl_s, 0
        for _ in range(_ROUNDS):
            lost = False
            for item in self._query(FREE, _after(idle_cutoff), newest_first=True, page=_FIRST_PAGE):
                if float(item.created) <= age_cutoff:  # too old to lend: pop_draining takes it
                    self._shift(item, AGED + item.state_at[1:], age=True)
                    continue
                lease = self._lease(item, owner, expires)
                if lease is not None:
                    return lease
                # Another borrower was first. Borrowers arriving together all go for the
                # newest, so try the next one rather than the newest again.
                lost, losses = True, losses + 1
                if losses >= _LOSSES:
                    return None
            if not lost:
                return None  # nothing lendable
        return None

    def register(
        self, session_id: str, owner: str, now: float, lease_ttl_s: float, capacity: int
    ) -> Lease | None:
        return self._register(
            session_id, owner, now, now + lease_ttl_s, capacity, token=secrets.randbits(63)
        )

    @_guarded
    def _register(
        self, session_id: str, owner: str, now: float, expires: float, capacity: int, token: int
    ) -> Lease | None:
        item = {
            **self._at(_SESSION + session_id),
            "state_at": _s(LEASED + _key(expires)),
            "created": _n(now),
            "used": _n(now),
            "tok": _n(token),
            "owner": _s(owner),
        }
        put = {"Put": {"Item": item, "ConditionExpression": "attribute_not_exists(#sk)"}}
        count = {
            "Update": {
                "Key": self._at(_COUNT),
                "UpdateExpression": "SET #h = if_not_exists(#h, :zero) + :one",
                "ConditionExpression": "attribute_not_exists(#h) OR #h < :capacity",
                "ExpressionAttributeValues": {
                    ":zero": _n(0),
                    ":one": _n(1),
                    ":capacity": _n(capacity),
                },
            }
        }
        # The same call sent again must get the same answer, and no other call that one.
        call = "\0".join(
            [self._table, self._pool, session_id, repr(now), repr(expires), str(token)]
        )
        request = hashlib.sha256(call.encode()).hexdigest()[:32]
        if not self._transact([put, count], request):
            return None  # tracked already, or the pool is full
        return Lease(session_id, token, owner, expires, False)

    @_guarded
    def renew(self, lease: Lease, now: float, lease_ttl_s: float) -> bool:
        return self._update(
            _SESSION + lease.session_id,
            "SET #sa = :to",
            "#t = :tok AND begins_with(#sa, :lent)",
            {
                ":to": _s(LEASED + _key(now + lease_ttl_s)),
                ":tok": _n(lease.token),
                ":lent": _s(LEASED),
            },
        )[0]

    @_guarded
    def release(self, lease: Lease, now: float, retire: bool = False) -> ReleaseResult:
        sk, held = _SESSION + lease.session_id, "#t = :tok AND begins_with(#sa, :lent)"
        values = {":tok": _n(lease.token), ":lent": _s(LEASED), ":now": _n(now)}
        if not retire:
            freed, was = self._update(
                sk,
                "SET #sa = :to, #u = :now",
                held + " AND attribute_not_exists(#d)",
                {**values, ":to": _s(FREE + _key(now))},
                old=True,
            )
            if freed:
                return "freed"
            if was is None or not _holds(was, lease):
                return "stale"
            # Doomed by a flush: retire it.
        retired, _ = self._update(
            sk,
            "SET #sa = :to, #u = :now REMOVE #d",  # in use until now, as far as we know
            held,
            {**values, ":to": _s(STOPPING + _key(now))},
        )
        return "retired" if retired else "stale"

    @_guarded
    def pop_draining(self, now: float, idle_cutoff: float, age_cutoff: float) -> str | None:
        for _ in range(_ROUNDS):
            item = next(self._query(AGED, page=1), None)
            if item is None:
                item = next(self._query(FREE, page=1), None)  # the least recently used
                if item is None:
                    return None
                if _unkey(item.state_at[1:]) > idle_cutoff and float(item.created) > age_cutoff:
                    return None  # lendable. One too old may lie above it: a borrow finds it
            if self._shift(item, STOPPING + _key(now), age=True):
                return item.session_id
        return None

    @_guarded
    def stopped(self, session_id: str) -> None:
        delete = {
            "Delete": {
                "Key": self._at(_SESSION + session_id),
                "ConditionExpression": "begins_with(#sa, :stopping)",
                "ExpressionAttributeValues": {":stopping": _s(STOPPING)},
            }
        }
        self._transact([delete, self._count_less()])

    @_guarded
    def stops_due(self, now: float, retry_after_s: float) -> list[str]:
        due = self._query(STOPPING, high=now - retry_after_s)
        return [item.session_id for item in due if self._shift(item, STOPPING + _key(now))]

    @_guarded
    def lease_due(
        self,
        owner: str,
        now: float,
        lease_ttl_s: float,
        idle_cutoff: float,
        age_cutoff: float,
        due_cutoff: float,
        keep: int,
    ) -> list[Lease]:
        newest: list[_Item] = []
        if keep > 0:
            for item in self._query(FREE, _after(idle_cutoff), newest_first=True, page=keep * 2):
                if float(item.created) > age_cutoff:
                    newest.append(item)
                    if len(newest) >= keep:
                        break
        due = (item for item in newest if float(item.used) <= due_cutoff)
        leases = (self._lease(item, owner, now + lease_ttl_s) for item in due)
        return [lease for lease in leases if lease is not None]

    @_guarded
    def reap(self, now: float, idle_timeout_s: float) -> ReapResult:
        out, idle_since, busy = ReapResult(), now - idle_timeout_s, []

        def forget(item: _Item) -> bool:  # one that keeps colliding waits for the next pass
            try:
                return self._forget(item)
            except StoreBusy as error:
                busy.append(error)
                return False

        for item in self._query(STOPPING):
            if float(item.used) <= idle_since and forget(item):
                out.stops_abandoned.append(item.session_id)
        for state in (FREE, AGED):
            for item in self._query(state, high=idle_since):
                if forget(item):
                    out.idle_gone.append(item.session_id)
        for item in self._query(LEASED, high=now):
            if self._shift(item, STOPPING + _key(now), used=now):
                out.expired_leases.append(item.session_id)
        if busy and not (out.stops_abandoned or out.idle_gone or out.expired_leases):
            raise busy[-1]  # nothing done at all: the pool hears it is busy
        return out

    @_guarded
    def mark_recreated(self, session_id: str, now: float) -> None:
        self._update(
            _SESSION + session_id, "SET #c = :now", "attribute_exists(#sk)", {":now": _n(now)}
        )

    @_guarded
    def flush(self, now: float) -> list[str]:
        out = [
            item.session_id
            for state in (FREE, AGED)
            for item in self._query(state)
            if self._shift(item, STOPPING + _key(now))
        ]
        return out + [item.session_id for item in self._query(LEASED) if self._doom(item, now)]

    def _doom(self, item: _Item, now: float) -> bool:
        """Retire a lent session when it comes back. If it came back meanwhile, retire it
        now (True: the caller stops it); if it was lent out again, doom that lease."""
        for _ in range(_ROUNDS):
            doomed, was = self._update(
                _SESSION + item.session_id,
                "SET #d = :yes",
                "#t = :tok AND begins_with(#sa, :lent)",
                {":yes": {"BOOL": True}, ":tok": {"N": item.token}, ":lent": _s(LEASED)},
                old=True,
            )
            if doomed or was is None:
                return False  # doomed, or gone
            item = _Item.of(was)
            if item.state_at[0] in (FREE, AGED) and self._shift(item, STOPPING + _key(now)):
                return True
            if item.state_at[0] == STOPPING:
                return False
        return False

    def take_grant(self, now: float, interval_s: float, tolerance_s: float) -> Grant | None:
        return self._grant(now, interval_s, tolerance_s, book=False)

    def book_grant(self, now: float, interval_s: float, tolerance_s: float) -> Grant:
        grant = self._grant(now, interval_s, tolerance_s, book=True)
        assert grant is not None  # a booking always gets one
        return grant

    @_guarded
    def _grant(self, now: float, interval_s: float, tolerance_s: float, book: bool) -> Grant | None:
        for _ in range(_SCHEDULE_ROUNDS):
            kept = self._client.get_item(
                TableName=self._table, Key=self._at(_SCHEDULE), ConsistentRead=True
            ).get("Item", {})
            upcoming = float(kept["next"]["N"]) if "next" in kept else -math.inf
            if upcoming > now + tolerance_s + interval_s + _AHEAD_S:
                upcoming = now  # written by a clock far ahead of this one: see _AHEAD_S
            slot = max(upcoming, now)
            wait = slot - tolerance_s - now
            if wait <= _ROUNDING_S:
                wait = 0.0
            elif not book:
                return None
            # A schedule's count starts at the time in microseconds, not at zero: one
            # made again after the table lost its items starts above every number the old
            # one gave out, so a grant from before cannot pass for one of its own.
            seq = int(kept["seq"]["N"]) if "seq" in kept else time.time_ns() // 1000
            changed, _ = self._update(
                _SCHEDULE,
                "SET #nx = :next, #sq = :new",
                "#sq = :seq" if "seq" in kept else "attribute_not_exists(#sq)",
                {":next": _n(slot + interval_s), ":new": _n(seq + 1)}
                | ({":seq": _n(seq)} if "seq" in kept else {}),
            )
            if changed:
                return Grant(wait, slot, seq + 1)
        raise StoreBusy("dynamodb: the schedule of new sessions kept changing")

    @_guarded
    def return_grant(self, grant: Grant) -> None:
        # Only while it is the latest change: nobody was given a slot since.
        self._update(
            _SCHEDULE,
            "SET #nx = :slot, #sq = :new",
            "#sq = :seq",
            {":slot": _n(grant.slot), ":seq": _n(grant.seq), ":new": _n(grant.seq + 1)},
        )

    @_guarded
    def snapshot(self, idle_cutoff: float, age_cutoff: float) -> PoolState:
        condition, wanted = "#p = :p AND begins_with(#sk, :s)", "#sa, #c"
        request: dict[str, Any] = {
            "TableName": self._table,
            "ConsistentRead": True,
            "KeyConditionExpression": condition,
            "ProjectionExpression": wanted,
            "ExpressionAttributeNames": _names(condition, wanted),
            "ExpressionAttributeValues": {":p": _s(self._pool), ":s": _s(_SESSION)},
        } | ({"Limit": _PAGE} if _PAGE else {})
        counts = {FREE: 0, AGED: 0, LEASED: 0, STOPPING: 0}
        while True:
            answer = self._client.query(**request)
            for raw in answer.get("Items", []):
                state_at = raw["state_at"]["S"]
                state = state_at[0]
                if state == FREE and not (
                    _unkey(state_at[1:]) > idle_cutoff and float(raw["created"]["N"]) > age_cutoff
                ):
                    state = AGED  # draining
                counts[state] += 1
            if "LastEvaluatedKey" not in answer:
                return PoolState(counts[FREE], counts[AGED], counts[LEASED], counts[STOPPING])
            request["ExclusiveStartKey"] = answer["LastEvaluatedKey"]

    @_guarded
    def lead(self, holder: str, now: float, ttl_s: float) -> bool:
        return self._update(
            _LEAD,
            "SET #ld = :holder, #le = :ends",
            "attribute_not_exists(#ld) OR #ld = :holder OR #le <= :now",
            {":holder": _s(holder), ":ends": _n(now + ttl_s), ":now": _n(now)},
        )[0]

    @_guarded
    def resign(self, holder: str) -> None:
        self._update(_LEAD, "REMOVE #ld, #le", "#ld = :holder", {":holder": _s(holder)})
