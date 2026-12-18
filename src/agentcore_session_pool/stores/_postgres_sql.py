"""The tables and statements of a PostgresStore.

Every statement is complete in itself: the store runs each on a connection in autocommit
mode, so each is one transaction and one round trip. `{s}` stands for the schema, quoted.

A session's row:

    state       F  free: lendable, by last use (the latest is lent first)
                A  free, but a borrow found it too old to lend: pop_draining takes it
                L  lent: lease_ends says until when
                S  on its way out: still alive at the runtime, so it keeps its slot
    created     when its microVM was made
    used        its last use
    token       while L: the fencing token of its lease (random, 63 bits). Otherwise the
                mark of the call that last changed it, so that the same call sent again
                finds what it did (`again`) rather than doing it twice
    stop_tried  while S: the last attempt to stop it
    doomed      while L: retire it when it comes back (a flush)

A pool's row holds the count of sessions held (`held`, those being stopped included: what
capacity limits), the schedule of new sessions (limits.Schedule's rules: `next_slot`,
`seq`, and `last_slot`, the slot last handed out, which a statement cannot read back
from next_slot - interval without rounding) and the keepers' lead.

A borrow locks the one session it takes, FOR UPDATE SKIP LOCKED: borrowers never wait for
each other, never take the same session, and never hide from each other more than the
session each is taking. Statements that change sessions in bulk (reap, stops_due) skip
locked rows too, and leave them to their next run; only flush waits for row locks, taken
in one order (by session), so two flushes cannot deadlock.

A statement sent again after its connection broke (`again` true) may find its own work
done already: it answers with that, found by the token or mark it was given, and does no
more. Only a statement sent again looks for its mark, which has no index: a scan of the
pool's rows, rare and bounded by capacity.
"""

from __future__ import annotations

SCHEMA_VERSION = 1

# Statements in one transaction; create_tables() runs them under a lock, so that processes
# starting together do not trip over each other's CREATE.
DDL = """\
CREATE SCHEMA IF NOT EXISTS {s};

CREATE TABLE IF NOT EXISTS {s}.sessions (
    pool        text             NOT NULL,
    session     text             NOT NULL,
    state       text             NOT NULL CHECK (state IN ('F', 'A', 'L', 'S')),
    created     double precision NOT NULL,
    used        double precision NOT NULL,
    token       bigint           NOT NULL,
    owner       text,
    lease_ends  double precision,
    stop_tried  double precision,
    doomed      boolean          NOT NULL DEFAULT false,
    PRIMARY KEY (pool, session)
);
-- Borrowing (the latest free first), draining (the oldest), idling out
CREATE INDEX IF NOT EXISTS sessions_by_use ON {s}.sessions (pool, state, used);
-- Leases running out
CREATE INDEX IF NOT EXISTS sessions_leased ON {s}.sessions (pool, lease_ends)
    WHERE state = 'L';

CREATE TABLE IF NOT EXISTS {s}.pools (
    pool       text             PRIMARY KEY,
    held       integer          NOT NULL DEFAULT 0,
    next_slot  double precision,
    last_slot  double precision,
    seq        bigint,
    grant_mark bigint,
    leader     text,
    lead_ends  double precision
);

CREATE TABLE IF NOT EXISTS {s}.schema_version (
    version     integer     PRIMARY KEY,
    applied_at  timestamptz NOT NULL DEFAULT now()
);
INSERT INTO {s}.schema_version (version) VALUES (1) ON CONFLICT DO NOTHING;
"""

# The time every caller shares, when the store goes by the server's clock.
_CLOCK = """\
WITH clock AS (
    SELECT CASE WHEN %(server_time)s
                THEN extract(epoch FROM clock_timestamp())::double precision
                ELSE %(now)s::double precision END AS t
)"""

STATEMENTS = {
    # The newest lendable session, locked alone (locking more would hide them from other
    # borrowers), lent; and every free one above it that is too old to lend set aside,
    # as a borrow walking down from the newest would -> (session, L or A) for each; no
    # row: nothing lendable
    "acquire": """\
WITH mine AS (
    SELECT session, state FROM {s}.sessions
    WHERE %(again)s AND pool = %(pool)s AND state IN ('L', 'A') AND token = %(token)s
), top AS (
    SELECT session, used FROM {s}.sessions
    WHERE pool = %(pool)s AND state = 'F' AND used > %(idle)s AND created > %(age)s
      AND NOT EXISTS (SELECT FROM mine)
    ORDER BY used DESC LIMIT 1
    FOR UPDATE SKIP LOCKED
), old AS (
    SELECT session FROM {s}.sessions
    WHERE pool = %(pool)s AND state = 'F' AND created <= %(age)s
      AND used > greatest(%(idle)s, coalesce((SELECT used FROM top), '-infinity'))
      AND NOT EXISTS (SELECT FROM mine)
    FOR UPDATE SKIP LOCKED
), lent AS (
    UPDATE {s}.sessions AS s
    SET state = 'L', token = %(token)s, owner = %(owner)s, lease_ends = %(ends)s
    FROM top
    WHERE s.pool = %(pool)s AND s.session = top.session
    RETURNING s.session, s.state
), aged AS (
    UPDATE {s}.sessions AS s
    SET state = 'A', token = %(token)s
    FROM old
    WHERE s.pool = %(pool)s AND s.session = old.session
    RETURNING s.session, s.state
)
SELECT session, state FROM lent
UNION ALL SELECT session, state FROM aged
UNION ALL SELECT session, state FROM mine""",
    # -> token: the new lease's, or the one this very call made before (sent again)
    "register": """\
WITH mine AS (
    SELECT token FROM {s}.sessions
    WHERE pool = %(pool)s AND session = %(session)s AND state = 'L'
      AND token = %(token)s AND created = %(now)s
), slot AS (
    INSERT INTO {s}.pools AS p (pool, held)
    SELECT %(pool)s, 1
    WHERE %(capacity)s > 0 AND NOT EXISTS (
        SELECT FROM {s}.sessions WHERE pool = %(pool)s AND session = %(session)s)
    ON CONFLICT (pool) DO UPDATE SET held = p.held + 1 WHERE p.held < %(capacity)s
    RETURNING 1
), made AS (
    INSERT INTO {s}.sessions (pool, session, state, created, used, token, owner, lease_ends)
    SELECT %(pool)s, %(session)s, 'L', %(now)s, %(now)s, %(token)s, %(owner)s, %(ends)s
    FROM slot
    RETURNING token
)
SELECT token FROM made UNION ALL SELECT token FROM mine""",
    "renew": """\
UPDATE {s}.sessions SET lease_ends = %(ends)s
WHERE pool = %(pool)s AND session = %(session)s AND state = 'L' AND token = %(token)s
RETURNING 1""",
    # -> the new state: F (freed) or S (retired); no row: stale
    "release": """\
WITH done AS (
    UPDATE {s}.sessions
    SET state = CASE WHEN doomed OR %(retire)s THEN 'S' ELSE 'F' END,
        stop_tried = CASE WHEN doomed OR %(retire)s THEN %(now)s END,
        used = %(now)s, owner = NULL, lease_ends = NULL, doomed = false, token = %(mark)s
    WHERE pool = %(pool)s AND session = %(session)s AND state = 'L' AND token = %(token)s
    RETURNING state
)
SELECT state FROM done
UNION ALL
SELECT state FROM {s}.sessions
WHERE %(again)s AND pool = %(pool)s AND session = %(session)s AND state IN ('F', 'S')
  AND token = %(mark)s""",
    # -> the session taken out, if any
    "pop_draining": """\
WITH mine AS (
    SELECT session FROM {s}.sessions
    WHERE %(again)s AND pool = %(pool)s AND state = 'S' AND token = %(mark)s
), aged AS (
    SELECT session FROM {s}.sessions
    WHERE pool = %(pool)s AND state = 'A' AND NOT EXISTS (SELECT FROM mine)
    ORDER BY used LIMIT 1
    FOR UPDATE SKIP LOCKED
), oldest AS (
    SELECT session, used, created FROM {s}.sessions
    WHERE pool = %(pool)s AND state = 'F' AND NOT EXISTS (SELECT FROM aged)
      AND NOT EXISTS (SELECT FROM mine)
    ORDER BY used LIMIT 1
    FOR UPDATE SKIP LOCKED
), pick AS (
    SELECT session FROM aged
    UNION ALL
    SELECT session FROM oldest WHERE NOT (used > %(idle)s AND created > %(age)s)
), done AS (
    UPDATE {s}.sessions AS s SET state = 'S', stop_tried = %(now)s, token = %(mark)s
    FROM pick
    WHERE s.pool = %(pool)s AND s.session = pick.session
    RETURNING s.session
)
SELECT session FROM done UNION ALL SELECT session FROM mine""",
    "stopped": """\
WITH gone AS (
    DELETE FROM {s}.sessions
    WHERE pool = %(pool)s AND session = %(session)s AND state = 'S'
    RETURNING 1
)
UPDATE {s}.pools SET held = held - (SELECT count(*) FROM gone)
WHERE pool = %(pool)s AND EXISTS (SELECT FROM gone)""",
    "stops_due": """\
WITH due AS (
    SELECT session FROM {s}.sessions
    WHERE pool = %(pool)s AND state = 'S' AND stop_tried + %(retry)s <= %(now)s
      AND NOT (%(again)s AND token = %(mark)s)
    FOR UPDATE SKIP LOCKED
), done AS (
    UPDATE {s}.sessions AS s SET stop_tried = %(now)s, token = %(mark)s
    FROM due
    WHERE s.pool = %(pool)s AND s.session = due.session
    RETURNING s.session
)
SELECT session FROM done
UNION ALL
SELECT session FROM {s}.sessions
WHERE %(again)s AND pool = %(pool)s AND state = 'S' AND token = %(mark)s""",
    # -> (session, token) for each one leased
    "lease_due": """\
WITH mine AS (
    SELECT session, token FROM {s}.sessions
    WHERE %(again)s AND pool = %(pool)s AND state = 'L' AND token = ANY(%(tokens)s::bigint[])
), newest AS (
    SELECT session, used FROM {s}.sessions
    WHERE pool = %(pool)s AND state = 'F' AND used > %(idle)s AND created > %(age)s
      AND NOT EXISTS (SELECT FROM mine)
    ORDER BY used DESC LIMIT %(keep)s
), due AS (
    SELECT session, row_number() OVER (ORDER BY used DESC) AS n
    FROM newest WHERE used <= %(due)s
), lent AS (
    UPDATE {s}.sessions AS s
    SET state = 'L', token = (%(tokens)s::bigint[])[due.n], owner = %(owner)s,
        lease_ends = %(ends)s
    FROM due
    WHERE s.pool = %(pool)s AND s.session = due.session AND s.state = 'F'
    RETURNING s.session, s.token
)
SELECT session, token FROM lent UNION ALL SELECT session, token FROM mine""",
    # -> (state the session was in, session): L expired, F / A idled out, S abandoned
    "reap": """\
WITH gone AS (
    DELETE FROM {s}.sessions AS s
    USING (
        SELECT session FROM {s}.sessions
        WHERE pool = %(pool)s AND state IN ('F', 'A', 'S') AND used + %(idle)s <= %(now)s
        FOR UPDATE SKIP LOCKED
    ) AS old
    WHERE s.pool = %(pool)s AND s.session = old.session
    RETURNING s.state, s.session
), expired AS (
    UPDATE {s}.sessions AS s
    SET state = 'S', used = %(now)s, stop_tried = %(now)s, owner = NULL,
        lease_ends = NULL, doomed = false, token = %(mark)s
    FROM (
        SELECT session FROM {s}.sessions
        WHERE pool = %(pool)s AND state = 'L' AND lease_ends <= %(now)s
        FOR UPDATE SKIP LOCKED
    ) AS late
    WHERE s.pool = %(pool)s AND s.session = late.session
    RETURNING s.session
), counted AS (
    UPDATE {s}.pools SET held = held - (SELECT count(*) FROM gone)
    WHERE pool = %(pool)s AND EXISTS (SELECT FROM gone)
)
SELECT 'L', session FROM expired
UNION ALL SELECT state, session FROM gone
UNION ALL
SELECT 'L', session FROM {s}.sessions
WHERE %(again)s AND pool = %(pool)s AND state = 'S' AND token = %(mark)s""",
    "mark_recreated": """\
UPDATE {s}.sessions SET created = %(now)s WHERE pool = %(pool)s AND session = %(session)s""",
    # -> (session, its new state): S to stop now, L doomed
    "flush": """\
WITH hit AS (
    SELECT session FROM {s}.sessions
    WHERE pool = %(pool)s AND state IN ('F', 'A', 'L')
    ORDER BY session
    FOR UPDATE
), done AS (
    UPDATE {s}.sessions AS s
    SET state = CASE WHEN s.state = 'L' THEN 'L' ELSE 'S' END,
        stop_tried = CASE WHEN s.state = 'L' THEN s.stop_tried ELSE %(now)s END,
        token = CASE WHEN s.state = 'L' THEN s.token ELSE %(mark)s END,
        doomed = (s.state = 'L')
    FROM hit
    WHERE s.pool = %(pool)s AND s.session = hit.session
    RETURNING s.session, s.state
)
SELECT session, state FROM done
UNION ALL
SELECT session, state FROM {s}.sessions
WHERE %(again)s AND pool = %(pool)s AND state = 'S' AND token = %(mark)s""",
    # -> (slot, seq, the time it went by); no row: not now (take only)
    "grant": _CLOCK
    + """, mine AS (
    SELECT last_slot, seq FROM {s}.pools
    WHERE %(again)s AND pool = %(pool)s AND grant_mark = %(mark)s
), done AS (
INSERT INTO {s}.pools AS p (pool, next_slot, last_slot, seq, grant_mark)
SELECT %(pool)s, t + %(interval)s, t, %(first_seq)s + 1, %(mark)s FROM clock
WHERE NOT EXISTS (SELECT FROM mine)
ON CONFLICT (pool) DO UPDATE SET
    grant_mark = %(mark)s,
    last_slot = greatest(coalesce(p.next_slot, '-infinity'), (SELECT t FROM clock)),
    next_slot = greatest(coalesce(p.next_slot, '-infinity'), (SELECT t FROM clock))
                + %(interval)s,
    seq = coalesce(p.seq, %(first_seq)s) + 1
WHERE NOT EXISTS (SELECT FROM mine) AND (%(book)s
   OR greatest(coalesce(p.next_slot, '-infinity'), (SELECT t FROM clock))
      - %(tolerance)s - (SELECT t FROM clock) <= 1e-9)
RETURNING p.last_slot, p.seq
)
SELECT last_slot, seq, (SELECT t FROM clock) FROM done
UNION ALL SELECT last_slot, seq, (SELECT t FROM clock) FROM mine""",
    "return_grant": """\
UPDATE {s}.pools SET next_slot = %(slot)s, seq = seq + 1
WHERE pool = %(pool)s AND seq = %(seq)s""",
    # -> one row if holder leads now
    "lead": _CLOCK
    + """
INSERT INTO {s}.pools AS p (pool, leader, lead_ends)
SELECT %(pool)s, %(holder)s, t + %(ttl)s FROM clock
ON CONFLICT (pool) DO UPDATE SET leader = excluded.leader, lead_ends = excluded.lead_ends
WHERE p.leader IS NULL OR p.leader = excluded.leader OR p.lead_ends <= (SELECT t FROM clock)
RETURNING 1""",
    "resign": """\
UPDATE {s}.pools SET leader = NULL, lead_ends = NULL
WHERE pool = %(pool)s AND leader = %(holder)s""",
    "state": """\
SELECT
    count(*) FILTER (WHERE state = 'F' AND used > %(idle)s AND created > %(age)s),
    count(*) FILTER (WHERE state = 'A' OR (state = 'F'
                     AND NOT (used > %(idle)s AND created > %(age)s))),
    count(*) FILTER (WHERE state = 'L'),
    count(*) FILTER (WHERE state = 'S')
FROM {s}.sessions WHERE pool = %(pool)s""",
}
