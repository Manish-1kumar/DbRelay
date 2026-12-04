# DbRelay soak test: SqlServer

**Result: PASS** (11/11 invariants)

**Environment:** GitHub Actions `ubuntu-latest`. SQL Server 2022 Developer Edition RTM-CU28 (16.0.4325.4, image `mcr.microsoft.com/mssql/server:2022-latest`) in a service container on the same runner. Workflow run 46277619931 (`soak.yml` with `provider=SqlServer`), commit `60021a9` (branch `per-key-ordering`): the 0.4.0 per-key ordering code (ADR 0007). The only later commit, `5fe7ebb`, adds a benchmark and documentation and does not change library code. About half of the transactions use one of 40 ordering keys, so this run also checks the two ordering invariants added to the original nine. The job limit is 6 hours, so the load phase is 5 h 20 min. This is the first SQL Server soak on GitHub Actions; earlier SQL Server runs used SQL Server Express on a laptop.

**Memory:** the long-lived worker w0 was at 142.5 MB at 30 min and stayed between 139.8 and 141.9 MB for the remaining 4 h 50 min. Threads (15-18) and handles (209-213) stayed flat.

**Logged failures:** 764 of the 767 `fail:` lines are the poison messages being dead-lettered, as designed. The other 3 are claims cut off by a connection kill (a transport-level error, and a session in the kill state); the dispatcher retried each one, which is the designed recovery path.

| Setting | Value |
|---|---|
| Started (UTC) | 2026-11-29 15:19 |
| Produce duration | 05:20:00 |
| Worker processes | 3 (w0 is never killed and is the memory-trend probe) |
| Target rate | ~1.7 msg/s, with a 10x burst for 20 s every 5 min |
| Dispatcher | BatchSize 50, MaxConcurrency 8, lease 10 s, timeout 3 s, MaxAttempts 8, batched acknowledgements on |
| Handler | 1-30 ms latency; 5% Retry, 2% throws; 2% of messages are poison and dead-lettered; success writes to a sink table before acknowledging |
| Producer | 1-5 messages per transaction; 20% of transactions rolled back |

## Load and chaos

| Measure | Value |
|---|---|
| Committed transactions / messages | 13,094 / 39,073 |
| Rolled-back transactions / messages | 3,350 / 10,093 |
| Poison messages committed | 764 |
| Keyed messages committed (ADR 0007) | 19,545 in up to 40 keys |
| Producer errors (transaction failed and rolled back) | 0 |
| Worker processes hard-killed | 313 |
| Workers stopped gracefully | 138 |
| Connection-kill rounds / sessions terminated | 286 / 1980 |
| Drain time after producing stopped | 0.0 s |

## Invariants

| Invariant | Result | Detail |
|---|---|---|
| Atomicity: every committed order has its outbox row | PASS | 0 missing of 39073 |
| Atomicity: no outbox row without a committed order | PASS | 0 orphans of 39073 |
| Atomicity: nothing from a rolled-back transaction was stored | PASS | 0 of 10093 rolled-back IDs found |
| Atomicity: nothing from a rolled-back transaction was delivered | PASS | 0 delivered |
| Completeness: every committed non-poison message was delivered | PASS | 38309 of 38309 (dead-lettered: 0) |
| Poison messages were dead-lettered, never delivered | PASS | 764 of 764 dead-lettered; 0 reached the sink |
| Nothing left Pending or Processing after the drain | PASS | 0 rows |
| Attempts bounded (<= MaxAttempts + 1 = 9) | PASS | max attempt_count 5 |
| Every Delivered row reached the external system (sink) | PASS | 0 rows |
| Ordering: each key's sequence is gap-free from 1 | PASS | 0 keys with gaps; 19,545 keyed messages in 40 keys |
| Ordering: per key, first deliveries reached the sink in sequence order | PASS | 0 out of order among 19,156 delivered keyed messages |

## At-least-once observations (allowed, not failures)

- Duplicate deliveries to the sink: **0** (0.000% of delivered messages). They are expected after hard kills (a message reached the sink, but the worker died before the acknowledgement), and after connection kills that interrupt an acknowledgement.
- Messages that reached the sink but are not Delivered: 0. For example, a message delivered, its acknowledgement lost, then dead-lettered after its remaining attempts failed.
- Non-poison messages dead-lettered: 0.

## Delivery latency (created_at to delivered_at, database clock)

| p50 | p95 | p99 | max | n |
|---|---|---|---|---|
| 102 ms | 414 ms | 609 ms | 10598 ms | 38,309 |

## Long-lived worker (w0) resource trend

| | After warm-up | Max | Last |
|---|---|---|---|
| Working set | 118.7 MB | 143.7 MB | 141.9 MB |
| Threads | 16 | 18 | 15 |
| Handles | 209 | 213 | 213 |

Max backlog seen: pending 7; max oldest-due age 9.6 s.

## Worker logs

- `fail:` lines (dead-letter and persist-failure logs, expected under chaos): 767
- Unexpected errors (unhandled exceptions, event 1011 "unexpected error while processing"): none
