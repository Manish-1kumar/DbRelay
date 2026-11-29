# DbRelay soak test: PostgreSql

**Result: PASS** (11/11 invariants)

**Environment:** GitHub Actions `ubuntu-latest`. PostgreSQL 17.12 (`postgres:17`) in a service container on the same runner. Workflow run 46277616588 (`soak.yml` with `provider=PostgreSql`), commit `60021a9` (branch `per-key-ordering`): the 0.4.0 per-key ordering code (ADR 0007). The only later commit, `5fe7ebb`, adds a benchmark and documentation and does not change library code. About half of the transactions use one of 40 ordering keys, so this run also checks the two ordering invariants added to the original nine. The job limit is 6 hours, so the load phase is 5 h 20 min. This is the first PostgreSQL soak on GitHub Actions; earlier PostgreSQL runs were on a laptop.

**Memory:** the long-lived worker w0 was at 130 MB at 30 min, 139 MB from 2 h to 4 h, and 144.1 MB from 4 h 30 min to the end. Threads (15-18) and handles (185-196) stayed flat.

**Logged failures:** 782 of the 1,625 `fail:` lines are the poison messages being dead-lettered, as designed. The other 843 are claims cut off by the chaos loop's connection kills (`57P01: terminating connection due to administrator command`); the dispatcher retried each one, which is the designed recovery path.

| Setting | Value |
|---|---|
| Started (UTC) | 2026-11-29 15:18 |
| Produce duration | 05:20:00 |
| Worker processes | 3 (w0 is never killed and is the memory-trend probe) |
| Target rate | ~1.7 msg/s, with a 10x burst for 20 s every 5 min |
| Dispatcher | BatchSize 50, MaxConcurrency 8, lease 10 s, timeout 3 s, MaxAttempts 8, batched acknowledgements on |
| Handler | 1-30 ms latency; 5% Retry, 2% throws; 2% of messages are poison and dead-lettered; success writes to a sink table before acknowledging |
| Producer | 1-5 messages per transaction; 20% of transactions rolled back |

## Load and chaos

| Measure | Value |
|---|---|
| Committed transactions / messages | 13,148 / 39,317 |
| Rolled-back transactions / messages | 3,212 / 9,580 |
| Poison messages committed | 782 |
| Keyed messages committed (ADR 0007) | 19,472 in up to 40 keys |
| Producer errors (transaction failed and rolled back) | 0 |
| Worker processes hard-killed | 306 |
| Workers stopped gracefully | 132 |
| Connection-kill rounds / sessions terminated | 284 / 3193 |
| Drain time after producing stopped | 0.0 s |

## Invariants

| Invariant | Result | Detail |
|---|---|---|
| Atomicity: every committed order has its outbox row | PASS | 0 missing of 39317 |
| Atomicity: no outbox row without a committed order | PASS | 0 orphans of 39317 |
| Atomicity: nothing from a rolled-back transaction was stored | PASS | 0 of 9580 rolled-back IDs found |
| Atomicity: nothing from a rolled-back transaction was delivered | PASS | 0 delivered |
| Completeness: every committed non-poison message was delivered | PASS | 38535 of 38535 (dead-lettered: 0) |
| Poison messages were dead-lettered, never delivered | PASS | 782 of 782 dead-lettered; 0 reached the sink |
| Nothing left Pending or Processing after the drain | PASS | 0 rows |
| Attempts bounded (<= MaxAttempts + 1 = 9) | PASS | max attempt_count 6 |
| Every Delivered row reached the external system (sink) | PASS | 0 rows |
| Ordering: each key's sequence is gap-free from 1 | PASS | 0 keys with gaps; 19,472 keyed messages in 40 keys |
| Ordering: per key, first deliveries reached the sink in sequence order | PASS | 0 out of order among 19,095 delivered keyed messages |

## At-least-once observations (allowed, not failures)

- Duplicate deliveries to the sink: **0** (0.000% of delivered messages). They are expected after hard kills (a message reached the sink, but the worker died before the acknowledgement), and after connection kills that interrupt an acknowledgement.
- Messages that reached the sink but are not Delivered: 0. For example, a message delivered, its acknowledgement lost, then dead-lettered after its remaining attempts failed.
- Non-poison messages dead-lettered: 0.

## Delivery latency (created_at to delivered_at, database clock)

| p50 | p95 | p99 | max | n |
|---|---|---|---|---|
| 105 ms | 493 ms | 903 ms | 10534 ms | 38,535 |

## Long-lived worker (w0) resource trend

| | After warm-up | Max | Last |
|---|---|---|---|
| Working set | 117.0 MB | 144.1 MB | 144.1 MB |
| Threads | 16 | 18 | 15 |
| Handles | 185 | 196 | 192 |

Max backlog seen: pending 6; max oldest-due age 1.0 s.

## Worker logs

- `fail:` lines (dead-letter and persist-failure logs, expected under chaos): 1,625
- Unexpected errors (unhandled exceptions, event 1011 "unexpected error while processing"): none
