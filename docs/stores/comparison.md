# Comparing stores

All shared stores give the same behaviour: one pool across processes, atomic borrows,
and fresh sessions instead of errors when the store is down. They differ in what you
have to run and how far they scale.

| | Memory (default) | Redis | DynamoDB | PostgreSQL |
| --- | --- | --- | --- | --- |
| Processes sharing a pool | One | Many | Many | Many |
| Needs a VPC | No | Yes (ElastiCache runs in a VPC) | No | Depends on the database (RDS runs in a VPC) |
| Clock for rate limit and Keeper lead | Process's own | Redis's | Each machine's | PostgreSQL's |
| One borrow + return | No network | p50 0.43 ms, p99 0.54 ms | DynamoDB Local: p50 4 ms, p99 12 ms | p50 0.78 ms, p99 1.07 ms |
| Throughput of one pool | 600,000+/s single thread | Ceiling not measured; ~6,000 borrow+return/s with 8 threads | ~160 borrow+return/s per pool name, estimated from DynamoDB's partition limit | Ceiling not measured; ~3,300/s with 8 threads |
| Cost with no traffic | None | Node runs all the time (not priced) | None (on-demand). With traffic: ~US$3.9 per million requests (estimated) | None extra (some load on your database) |
| When the store fails | Can't (in process) | Fresh sessions (cold starts); returns are replayed on recovery | Same | Same |
| Tested on | Full test suite | Redis 7.4, standalone and one-node cluster | DynamoDB Local only | Local PostgreSQL 17 only |

The latency and throughput figures come from a benchmark on one machine, with the
servers in Docker (450 calls on one thread, and 450 on each of 8 threads). Compare stores
with each other, not with cloud latency.

Guides: [Redis](redis.md), [DynamoDB](dynamodb.md), [PostgreSQL](postgresql.md). You can
also write your own store ([how it works](../how-it-works.md#writing-your-own-store)).
