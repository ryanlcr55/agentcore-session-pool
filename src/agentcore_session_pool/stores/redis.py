"""Redis store: one pool of sessions for every process on the same Redis and pool name.

Each method is one Lua script. Redis runs a script from start to finish before it
serves anyone else, which is all the atomicity the SessionStore contract asks for.

A pool's nine keys are "<prefix>:{<name>}:<part>". The braces make a hash tag: a
cluster keeps keys with the same tag on one node, where a script can reach them all.

    created     hash  session -> when its microVM was made; one entry per session held
    holder      hash  session -> the token of its lease, while it is lent
    leased      zset  lent sessions, by when their lease runs out
    free        zset  lendable sessions, by last use: the latest is lent first
    aged        zset  free sessions a borrow found too old to lend, by last use
    stopping    zset  sessions on their way out, by last use
    stop_tried  zset  the same sessions, by the last attempt to stop them
    doomed      set   lent sessions to retire when they come back
    meta        hash  token: the last lease token; next, seq: the new-session schedule;
                      leader, lead_ends: the keeper that leads, and until when

Times go in as repr(float) and are kept and sent back as text with every digit. Lua's
own number-to-text keeps 14 digits, a tenth of a millisecond at today's dates, and a
number returned from a script is cut down to an integer.

A client that gets no reply sends its command again, so every script may run twice.
Nothing breaks, and a registration sent again gets the lease it already made. What
any other lost run took comes back by itself, at a cost: a session borrowed for
nobody is stopped when that lease runs out, a stop waits until it comes due again,
a slot in the schedule goes unused.

Redis must not evict these keys: none has an expiry, so maxmemory-policy noeviction
or any volatile-* policy is safe and an allkeys-* policy is not. Losing some of a
pool's keys and not others leaves sessions that are never lent and never leave.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from queue import Empty, LifoQueue
from typing import Any, Protocol, cast

from ..limits import Grant
from .base import Lease, PoolState, ReapResult, ReleaseResult, StoreBusy, StoreUnavailable

_PREFIX = "agentcore-session-pool"
_monotonic = time.monotonic  # what "try again in a moment" is timed by
_PARTS = (
    "created",
    "holder",
    "leased",
    "free",
    "aged",
    "stopping",
    "stop_tried",
    "doomed",
    "meta",
)

_SHARED = """
local created, holder, leased, free, aged, stopping, stop_tried, doomed, meta =
  KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[5], KEYS[6], KEYS[7], KEYS[8], KEYS[9]
local call = redis.call

local function num(text)  -- repr() of a Python float
  if text == 'inf' then return math.huge end
  if text == '-inf' then return -math.huge end
  return tonumber(text)
end

local function whole(number)  -- tostring() turns a large count into 1e+15
  return string.format('%.0f', number)
end

local function lease(session, expires)  -- its new token
  local token = whole(call('HINCRBY', meta, 'token', 1))
  call('HSET', holder, session, token)
  call('ZADD', leased, expires, session)
  return token
end

local function end_lease(session)  -- 1 if it was to be retired on return
  call('HDEL', holder, session)
  call('ZREM', leased, session)
  return call('SREM', doomed, session)
end

-- Out of lending for good. It keeps its entry in `created`, and so its slot, until
-- stopped() or reap() removes it. Whoever asked makes the first attempt to stop it.
local function stop_wanted(session, last_used, now)
  call('ZADD', stopping, last_used, session)
  call('ZADD', stop_tried, now, session)
end
"""

_SCRIPTS = {
    # expires, idle_cutoff, age_cutoff -> {session, token} or nil
    "acquire": """
local idle_cutoff, age_cutoff = num(ARGV[2]), num(ARGV[3])
while true do
  local newest = call('ZREVRANGE', free, 0, 0, 'WITHSCORES')
  if #newest == 0 or tonumber(newest[2]) <= idle_cutoff then
    return false  -- nothing, or the newest is too idle and so is everything under it
  end
  call('ZREM', free, newest[1])
  if num(call('HGET', created, newest[1])) > age_cutoff then
    return {newest[1], lease(newest[1], ARGV[1])}
  end
  call('ZADD', aged, newest[2], newest[1])  -- too old to lend: pop_draining takes it
end
""",
    # session, now, expires, capacity -> token or nil
    "register": """
if call('HGET', created, ARGV[1]) == ARGV[2]
   and tonumber(call('ZSCORE', leased, ARGV[1])) == tonumber(ARGV[3]) then
  return call('HGET', holder, ARGV[1])  -- this same call, sent again: the lease it made
end
if call('HLEN', created) >= tonumber(ARGV[4]) or call('HEXISTS', created, ARGV[1]) == 1 then
  return false
end
call('HSET', created, ARGV[1], ARGV[2])
return lease(ARGV[1], ARGV[3])
""",
    # session, token, expires -> 1 or 0
    "renew": """
if call('HGET', holder, ARGV[1]) ~= ARGV[2] then return 0 end
call('ZADD', leased, ARGV[3], ARGV[1])
return 1
""",
    # session, token, now, retire -> 'freed', 'retired' or 'stale'
    "release": """
if call('HGET', holder, ARGV[1]) ~= ARGV[2] then return 'stale' end
if end_lease(ARGV[1]) == 1 or ARGV[4] == '1' then
  stop_wanted(ARGV[1], ARGV[3], ARGV[3])  -- in use until now, as far as we know
  return 'retired'
end
call('ZADD', free, ARGV[3], ARGV[1])
return 'freed'
""",
    # now, idle_cutoff, age_cutoff -> session or nil
    "pop_draining": """
local out = call('ZPOPMIN', aged)
if #out == 0 then
  out = call('ZRANGE', free, 0, 0, 'WITHSCORES')  -- the least recently used
  if #out == 0 then return false end
  if tonumber(out[2]) > num(ARGV[2]) and num(call('HGET', created, out[1])) > num(ARGV[3]) then
    return false  -- lendable. One too old may lie above it: a borrow finds that one
  end
  call('ZREM', free, out[1])
end
stop_wanted(out[1], out[2], ARGV[1])
return out[1]
""",
    # session
    "stopped": """
if call('ZREM', stopping, ARGV[1]) == 1 then
  call('ZREM', stop_tried, ARGV[1])
  call('HDEL', created, ARGV[1])
end
return 1
""",
    # now, tried_before -> sessions
    "stops_due": """
local due = call('ZRANGEBYSCORE', stop_tried, '-inf', ARGV[2])
for _, session in ipairs(due) do call('ZADD', stop_tried, ARGV[1], session) end
return due
""",
    # expires, idle_cutoff, age_cutoff, due_cutoff, keep -> {session, token, ...}
    "lease_due": """
local age_cutoff, due_cutoff, keep = num(ARGV[3]), num(ARGV[4]), tonumber(ARGV[5])
local newest, seen = {}, 0  -- the `keep` most recently used lendable ones, with their times
while #newest < keep * 2 do
  local some = call('ZREVRANGEBYSCORE', free, '+inf', '(' .. ARGV[2],
                    'WITHSCORES', 'LIMIT', seen, 64)
  if #some == 0 then break end
  for i = 1, #some, 2 do
    if #newest < keep * 2 and num(call('HGET', created, some[i])) > age_cutoff then
      newest[#newest + 1] = some[i]
      newest[#newest + 1] = some[i + 1]
    end
  end
  seen = seen + 64
end
local out = {}
for i = 1, #newest, 2 do
  if tonumber(newest[i + 1]) <= due_cutoff then
    call('ZREM', free, newest[i])
    out[#out + 1] = newest[i]
    out[#out + 1] = lease(newest[i], ARGV[1])
  end
end
return out
""",
    # now, idle_since -> {expired leases, idled out, stops given up}
    "reap": """
local idle_gone, abandoned = {}, call('ZRANGEBYSCORE', stopping, '-inf', ARGV[2])
for _, session in ipairs(abandoned) do
  call('ZREM', stopping, session)
  call('ZREM', stop_tried, session)
  call('HDEL', created, session)
end
for _, key in ipairs({free, aged}) do
  for _, session in ipairs(call('ZRANGEBYSCORE', key, '-inf', ARGV[2])) do
    call('ZREM', key, session)
    call('HDEL', created, session)
    idle_gone[#idle_gone + 1] = session
  end
end
local expired = call('ZRANGEBYSCORE', leased, '-inf', ARGV[1])
for _, session in ipairs(expired) do
  end_lease(session)
  stop_wanted(session, ARGV[1], ARGV[1])
end
return {expired, idle_gone, abandoned}
""",
    # session, now
    "mark_recreated": """
if call('HEXISTS', created, ARGV[1]) == 1 then call('HSET', created, ARGV[1], ARGV[2]) end
return 1
""",
    # now -> sessions
    "flush": """
local out = {}
for _, key in ipairs({free, aged}) do
  local all = call('ZRANGE', key, 0, -1, 'WITHSCORES')
  for i = 1, #all, 2 do
    stop_wanted(all[i], all[i + 1], ARGV[1])
    out[#out + 1] = all[i]
  end
  call('DEL', key)
end
for _, session in ipairs(call('ZRANGE', leased, 0, -1)) do call('SADD', doomed, session) end
return out
""",
    # now, interval, tolerance, book, server_time, first_seq -> {wait, slot, seq} or nil
    # The rules are limits.Schedule's.
    "grant": """
local now, interval, tolerance = num(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
if ARGV[5] == '1' then  -- one clock for every caller: theirs differ
  local time = call('TIME')
  now = time[1] + time[2] / 1000000
end
local kept = call('HMGET', meta, 'next', 'seq')
local slot = math.max(kept[1] and num(kept[1]) or -math.huge, now)
local wait = slot - tolerance - now
if wait <= 1e-9 then
  wait = 0
elseif ARGV[4] ~= '1' then
  return false
end
local seq = (kept[2] and tonumber(kept[2]) or tonumber(ARGV[6])) + 1
call('HSET', meta, 'next', string.format('%.17g', slot + interval), 'seq', whole(seq))
return {string.format('%.17g', wait), string.format('%.17g', slot), whole(seq)}
""",
    # holder, now, ttl, server_time -> 1 if holder leads now, else 0
    "lead": """
local now = num(ARGV[2])
if ARGV[4] == '1' then
  local time = call('TIME')
  now = time[1] + time[2] / 1000000
end
local kept = call('HMGET', meta, 'leader', 'lead_ends')
if kept[1] and kept[1] ~= ARGV[1] and num(kept[2]) > now then return 0 end
call('HSET', meta, 'leader', ARGV[1], 'lead_ends', string.format('%.17g', now + num(ARGV[3])))
return 1
""",
    # holder
    "resign": """
if call('HGET', meta, 'leader') == ARGV[1] then call('HDEL', meta, 'leader', 'lead_ends') end
return 1
""",
    # slot, seq
    "return_grant": """
local seq = call('HGET', meta, 'seq')
if seq and seq == ARGV[2] then  -- still the latest change: nobody was given a slot since
  call('HSET', meta, 'next', ARGV[1], 'seq', whole(tonumber(seq) + 1))
end
return 1
""",
    # idle_cutoff, age_cutoff -> {free, draining, leased, stopping}
    "snapshot": """
local age_cutoff, lendable = num(ARGV[2]), 0
for _, session in ipairs(call('ZRANGEBYSCORE', free, '(' .. ARGV[1], '+inf')) do
  if num(call('HGET', created, session)) > age_cutoff then lendable = lendable + 1 end
end
return {lendable, call('ZCARD', free) - lendable + call('ZCARD', aged),
        call('ZCARD', leased), call('ZCARD', stopping)}
""",
}


class _Client(Protocol):
    """What the store asks of a client: redis.Redis and redis.cluster.RedisCluster have it."""

    def register_script(self, script: str) -> Callable[..., Any]: ...

    def close(self) -> None: ...


_RETURNS = frozenset({"release", "stopped"})  # calls that give a place back


class _AllConnectionsBusy(Exception):
    """from_url's connections all stayed in use for timeout_s: this process is busy, Redis
    is not down, so only the call that waited fails."""


class _ConnectionQueue(LifoQueue[Any]):
    """The free connections of from_url's pool. A wait that runs out raises
    _AllConnectionsBusy, which redis-py would otherwise report as a ConnectionError,
    the same as a Redis that cannot be reached."""

    def get(self, block: bool = True, timeout: float | None = None) -> Any:
        try:
            return super().get(block, timeout)
        except Empty:
            if block:
                raise _AllConnectionsBusy("no free connection to redis") from None
            raise


class RedisStore:
    shared = True

    def __init__(
        self,
        client: _Client,
        name: str = "default",
        *,
        returns_client: _Client | None = None,
        prefix: str = _PREFIX,
        server_time: bool = True,
        retry_after_s: float = 1.0,
    ) -> None:
        """client: a redis.Redis, or a redis.cluster.RedisCluster for a cluster of more
        than one shard. Give it timeouts, and no more than one retry: left to its
        defaults redis.Redis(host=...) spends several seconds on a server that is
        down before it gives up. from_url() makes one that gives up quickly.
        returns_client: a second client, with connections of its own, for the calls that
        give a place back (release, stopped). Under load they then never queue behind
        borrows for a connection: a return is what frees a session for the callers
        waiting, so a return held up makes every one of them wait longer. from_url()
        keeps a tenth as many connections as max_connections, at least 2, for them.
        name: the pool. Processes with the same name on the same Redis share its
        sessions, so use one name per runtime endpoint.
        server_time: time new sessions and the keepers' lead by Redis's clock, which
        every caller shares, and not by each caller's own. False is for a Redis that
        does not let a script read the time.
        retry_after_s: after Redis could not be reached, fail every call at once for
        this long, then let one call try again while the rest still fail at once.
        Callers then do not each wait for a timeout of their own."""
        import redis

        if any(brace in prefix + name for brace in "{}"):
            raise ValueError("prefix and name can't contain { or }: they mark the hash tag")
        self._client = client
        self._returns_client = client if returns_client is None else returns_client
        self._keys = [f"{prefix}:{{{name}}}:{part}" for part in _PARTS]
        self._scripts = {
            method: (self._returns_client if method in _RETURNS else client).register_script(
                _SHARED + body
            )
            for method, body in _SCRIPTS.items()
        }
        self._server_time = server_time
        self._retry_after_s = retry_after_s
        self._try_again_at: float | None = None  # set while Redis is unreachable
        self._unreachable_because = ""
        errors = redis.exceptions
        # A cluster client that finds no node raises outside the RedisError family.
        self._error = (errors.RedisError, errors.RedisClusterException)
        self._unreachable = (
            errors.ConnectionError,
            errors.TimeoutError,
            errors.ClusterDownError,
            errors.RedisClusterException,
        )

    @classmethod
    def from_url(
        cls,
        url: str,
        name: str = "default",
        *,
        timeout_s: float = 0.5,
        max_connections: int = 100,
        prefix: str = _PREFIX,
        server_time: bool = True,
        retry_after_s: float = 1.0,
    ) -> RedisStore:
        """A store with a client of its own, e.g. from_url("rediss://host:6379/0", "my-agent").
        timeout_s is for connecting, for each reply, and for a free connection. A call
        that fails is sent once more right away, which is what a connection the server
        has closed needs; after that the store counts as unreachable.
        max_connections: open to Redis at once. A caller beyond it waits for one to come
        free, up to timeout_s. If none does, that call fails but the store does not count
        as unreachable: the process is busy, Redis is not down. A tenth as many more, at
        least 2, are kept for returns (see returns_client)."""
        import redis
        from redis.backoff import NoBackoff
        from redis.retry import Retry

        def client_of(connections: int) -> Any:
            pool = redis.BlockingConnectionPool.from_url(
                url,
                max_connections=connections,
                timeout=timeout_s,
                queue_class=_ConnectionQueue,
                socket_timeout=timeout_s,
                socket_connect_timeout=timeout_s,
                retry=Retry(NoBackoff(), 1),
            )
            client = redis.Redis(connection_pool=pool)
            client.auto_close_connection_pool = True  # closed with the client
            return client

        return cls(
            client_of(max_connections),
            name,
            returns_client=client_of(max(2, max_connections // 10)),
            prefix=prefix,
            server_time=server_time,
            retry_after_s=retry_after_s,
        )

    def close(self) -> None:
        """Close the clients' connections: for a store made by from_url, whose clients
        nothing else holds."""
        self._client.close()
        if self._returns_client is not self._client:
            self._returns_client.close()

    def _run(self, method: str, *args: str | int) -> Any:
        try_again_at = self._try_again_at
        if try_again_at is not None:  # unreachable when last tried
            now = _monotonic()
            if now < try_again_at:
                raise StoreUnavailable(f"redis, a moment ago: {self._unreachable_because}")
            # This call finds out. Until it has its answer, the others still fail at once.
            self._try_again_at = now + self._retry_after_s
        try:
            reply = self._scripts[method](keys=self._keys, args=args)
        except _AllConnectionsBusy as error:  # not unreachable: the others go on
            raise StoreBusy(f"redis: {error}") from error
        except self._error as error:
            gone = isinstance(error, self._unreachable)  # any other error is an answer
            self._unreachable_because = str(error)
            self._try_again_at = _monotonic() + self._retry_after_s if gone else None
            raise StoreUnavailable(f"redis: {error}") from error
        self._try_again_at = None
        return reply

    # -- contract -------------------------------------------------------
    def acquire(
        self, owner: str, now: float, lease_ttl_s: float, idle_cutoff: float, age_cutoff: float
    ) -> Lease | None:
        expires = now + lease_ttl_s
        got = self._run("acquire", _num(expires), _num(idle_cutoff), _num(age_cutoff))
        return None if got is None else Lease(_text(got[0]), int(got[1]), owner, expires, True)

    def register(
        self, session_id: str, owner: str, now: float, lease_ttl_s: float, capacity: int
    ) -> Lease | None:
        expires = now + lease_ttl_s
        token = self._run("register", session_id, _num(now), _num(expires), capacity)
        return None if token is None else Lease(session_id, int(token), owner, expires, False)

    def renew(self, lease: Lease, now: float, lease_ttl_s: float) -> bool:
        return bool(self._run("renew", lease.session_id, lease.token, _num(now + lease_ttl_s)))

    def release(self, lease: Lease, now: float, retire: bool = False) -> ReleaseResult:
        result = self._run("release", lease.session_id, lease.token, _num(now), int(retire))
        return cast(ReleaseResult, _text(result))

    def pop_draining(self, now: float, idle_cutoff: float, age_cutoff: float) -> str | None:
        got = self._run("pop_draining", _num(now), _num(idle_cutoff), _num(age_cutoff))
        return None if got is None else _text(got)

    def stopped(self, session_id: str) -> None:
        self._run("stopped", session_id)

    def stops_due(self, now: float, retry_after_s: float) -> list[str]:
        return _texts(self._run("stops_due", _num(now), _num(now - retry_after_s)))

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
        expires = now + lease_ttl_s
        cutoffs = (_num(idle_cutoff), _num(age_cutoff), _num(due_cutoff))
        got = self._run("lease_due", _num(expires), *cutoffs, keep)
        pairs = zip(got[::2], got[1::2], strict=True)
        return [Lease(_text(sid), int(token), owner, expires, True) for sid, token in pairs]

    def reap(self, now: float, idle_timeout_s: float) -> ReapResult:
        expired, idle_gone, abandoned = self._run("reap", _num(now), _num(now - idle_timeout_s))
        return ReapResult(_texts(expired), _texts(idle_gone), _texts(abandoned))

    def mark_recreated(self, session_id: str, now: float) -> None:
        self._run("mark_recreated", session_id, _num(now))

    def flush(self, now: float) -> list[str]:
        return _texts(self._run("flush", _num(now)))

    def take_grant(self, now: float, interval_s: float, tolerance_s: float) -> Grant | None:
        got = self._grant(now, interval_s, tolerance_s, book=False)
        return None if got is None else _as_grant(got)

    def book_grant(self, now: float, interval_s: float, tolerance_s: float) -> Grant:
        return _as_grant(self._grant(now, interval_s, tolerance_s, book=True))

    def return_grant(self, grant: Grant) -> None:
        self._run("return_grant", _num(grant.slot), grant.seq)

    def snapshot(self, idle_cutoff: float, age_cutoff: float) -> PoolState:
        free, draining, leased, stopping = self._run(
            "snapshot", _num(idle_cutoff), _num(age_cutoff)
        )
        return PoolState(free, draining, leased, stopping)

    def lead(self, holder: str, now: float, ttl_s: float) -> bool:
        clock = int(self._server_time)
        return bool(self._run("lead", holder, _num(now), _num(ttl_s), clock))

    def resign(self, holder: str) -> None:
        self._run("resign", holder)

    def _grant(self, now: float, interval_s: float, tolerance_s: float, book: bool) -> Any:
        # A schedule's count starts at the time in microseconds, not at zero: one made
        # again after Redis lost its data starts above every number the old one gave
        # out, so a grant from before cannot pass for one of its own.
        first_seq = time.time_ns() // 1000
        spacing = (_num(interval_s), _num(tolerance_s))
        clock = (int(book), int(self._server_time))
        return self._run("grant", _num(now), *spacing, *clock, first_seq)


def _num(value: float) -> str:
    """Every digit of a time, and inf / -inf for cutoffs that rule nothing out."""
    return repr(float(value))


def _as_grant(reply: list[bytes | str]) -> Grant:
    wait, slot, seq = reply
    return Grant(float(wait), float(slot), int(seq))


def _text(reply: bytes | str) -> str:
    return reply.decode() if isinstance(reply, bytes) else reply


def _texts(replies: list[bytes | str]) -> list[str]:
    return [_text(reply) for reply in replies]
