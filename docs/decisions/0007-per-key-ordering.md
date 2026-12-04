# ADR 0007: Per-key ordering

- **Status:** Accepted, 2026-11-29
- **Deciders:** project owner (approved the design, the "dead letter releases its key" policy and the name `OrderingKey`),
  principal architect
- **Resolves:** the roadmap item "per-key ordering" (README, `docs/architecture-proposal.md`), and user feedback asking for
  ordering by aggregate ID
- **Target:** 0.4.0. The API changes are additive; the schema goes to version 2.

## Context

- DbRelay gives **no ordering guarantee** today:
  - claims are roughly ordered by `available_at`;
  - several messages are delivered in parallel (`MaxConcurrency`), by several workers;
  - a retried message goes back in the queue behind newer ones.
- Users rarely need global order. They need order **per entity**: `OrderCreated` before `OrderShipped` for the same order,
  while different orders proceed in parallel.
- The feature has to keep every invariant: the caller's transaction, database-clock leases, lock-token fencing, attempts
  counted at claim, and at-least-once delivery (never exactly-once).
- It has to work the same on all five databases (PostgreSQL, SQL Server, Oracle, MySQL, MariaDB).
- The storage SPI evolves only through optional capability interfaces (ADR 0003).

There are two separate problems:

1. **Defining the order.** "Earlier" must mean *committed earlier*.
   - Two transactions can insert messages for the same key and commit in the opposite order.
   - Insertion time, `created_at` or an identity value then disagree with what the database actually committed.
   - `created_at` is also identical for every row inserted in one PostgreSQL transaction.
2. **Enforcing the order.** A message must not be delivered while an earlier message with the same key is still pending,
   leased or waiting to be retried.

## The guarantee

For messages that share an **ordering key**:

> A message is not handed to the delivery handler until every earlier message with the same key has been **delivered**
> (acknowledged) or **dead-lettered**. "Earlier" means earlier in that key's sequence, which is the order in which the
> enqueuing transactions committed.

What follows from it, and what will be documented next to it:

- **At-least-once still applies.**
  - An earlier message can be delivered again after a crash, so the receiver may see `A, A, B`.
  - A later message is never delivered for the first time before an earlier one has been acknowledged.
- **One message in flight per key.**
  - Throughput for a single key is one delivery at a time.
  - Different keys still run in parallel.
- **Head-of-line blocking.**
  - While the first message of a key is waiting for a retry, the rest of that key waits too.
  - Other keys are not affected.
- **A dead-lettered message releases its key**, and the next message continues.
  - Requeueing that dead letter later delivers it out of order. The requeue documentation will say so.
- **Scheduled messages hold their key.** A keyed message with `DeliverAt` or `Delay` blocks later messages of that key until
  it is due and delivered.
- **Messages without a key are unchanged:** no ordering, full parallelism, and no extra cost.
- **One exception: a handler that ignores cancellation and runs past its lease.**
  - The lease is already validated to be at least twice `DeliveryTimeout`, so this needs a handler that does not honour its
    cancellation token.
  - When it happens, the late run of an earlier message can finish after a later one.

## Options considered

### Defining the order

1. **Insertion order only** (an identity or sequence column, or `created_at`), and tell users "never enqueue the same key from
   concurrent transactions". Rejected: when the rule is broken, ordering is silently wrong. A library whose guarantees are
   all written down and tested should not depend on that.
2. **Database advisory locks**: `pg_advisory_xact_lock`, `sp_getapplock`, `DBMS_LOCK`, `GET_LOCK`. Rejected:
   - MySQL and MariaDB `GET_LOCK` is held by the session, not by the transaction. DbRelay would have to release it after the
     caller's commit, and it never sees that commit.
   - Oracle `DBMS_LOCK` needs an extra grant.
3. **A key table with a per-key counter** (chosen):
   - The new table is `{table}_keys (ordering_key PRIMARY KEY, next_seq, updated_at)`.
   - When a keyed message is enqueued, DbRelay upserts the key's row **in the caller's transaction** and reserves sequence
     numbers from `next_seq`.
   - The row lock is held until the caller commits or rolls back. Concurrent transactions for the same key therefore
     serialize, and each one's sequence numbers come after everything committed before it.
   - Every database has an upsert: `ON CONFLICT` (PostgreSQL), `MERGE` (SQL Server and Oracle), and
     `ON DUPLICATE KEY UPDATE` (MySQL and MariaDB).
   - DbRelay still never commits, rolls back or disposes the caller's transaction (invariant 1).

### Enforcing the order

- **A. A head check in the claim** (chosen).
  - A keyed message is claimable only if no message with the same key and a lower `ordering_seq` is Pending or Processing.
  - The check is an indexed `NOT EXISTS` on `(ordering_key, ordering_seq)`, limited to status Pending and Processing.
  - Because only the first message of a key qualifies, a batch can never hold two messages of one key.
  - The acknowledge, retry, dead-letter and release statements do not change.
  - A crashed worker's lease expires as it does today: the message stays Processing, so it still blocks the rest of its key,
    and it is claimed again.
- **B. Parking and promotion** (deferred).
  - Later messages of a key would be inserted as "not due", then made due when the message before them completes.
  - Claims stay fast even when one key has a large backlog.
  - But every completion statement changes in four providers, including the batched ones.
  - It also needs either the key lock at acknowledgement time or a background sweeper. Without one, a message enqueued while
    the earlier message completes can stay parked for ever.
  - Revisit it if measurements show that A's cost matters.
- **C. Ordering in the dispatcher's memory.** Rejected: it works only for a single process, and DbRelay runs several workers.

**The cost of A.** The later messages of a stuck key are still "due". Each claim therefore walks past them in the claim index,
with one anti-join probe per row. A key with thousands of waiting messages, for example because its receiver is down, slows
every claim a little. A benchmark measured this with a 10,000-message backlog on one key.

**Measured (2026-11-29):** with 10,000 messages behind one stuck key, a claim of 100 took 432 ms on PostgreSQL and 242 ms on
SQL Server, against 16.5 and 17.2 ms without keys. See `docs/benchmarks.md`, section 4.

## Decision

### Public API (additive)

- `EnqueueOptions.OrderingKey` (`string?`, 1 to 256 characters).
  - `EnqueueManyAsync` applies it to every message in the call, which are then ordered in list order. This suits the
    "several events of one aggregate" case.
- `OutboxMessage.OrderingKey`, so the handler can see the key.
- `OutboxMessageDetails.OrderingKey` and `OrderingSequence`, for administration and diagnostics.

### Storage SPI (ADR 0003 pattern)

- `OutboxRecord.OrderingKey` (`init`).
- **New capability interface `DbRelay.Storage.IOrderedOutboxStore`.**
  - A store implements it to declare that `InsertAsync`, `InsertStandaloneAsync` and `ClaimAsync` honour ordering keys.
  - `Outbox` throws `NotSupportedException` when a key is given and the configured store does not implement it. A
    third-party provider can therefore never drop the guarantee silently.
- All four built-in providers implement it. The conformance suite gains an ordering section, which runs only for stores that
  implement it.

### Schema version 2 (additive)

- Two nullable columns on the outbox table:
  - `ordering_key`: text, 256 characters, using each database's existing string type;
  - `ordering_seq`: a 64-bit integer.
- A claim-side index on `(ordering_key, ordering_seq)` that covers only status 0 and 1 and keyed rows:
  - partial in PostgreSQL;
  - filtered in SQL Server;
  - function-based in Oracle;
  - on generated columns in MySQL and MariaDB, the same technique the claim index already uses.
- The key table `{table}_keys`.
  - Each provider keeps every derived name within its database's identifier limit.
  - PostgreSQL shortens a name longer than 63 characters deterministically with a hash of the table name, exactly as it
    already does for index names.
  - MySQL table names are already limited to 58 characters, so `{table}_keys` still fits its 64-character limit.
- `schema_version` moves to 2.
- **`EnsureCreatedAsync` brings an existing version 1 schema up to version 2.**
  - It only adds a column, an index or a table, each step idempotent.
  - It never drops anything or rewrites existing rows: the new columns are nullable and are not backfilled.
  - `GetCreateScript()` returns the same idempotent script, so migration tools can run it.
  - The documented promise changes from "never alters anything" to "never drops or rewrites anything; it only adds".

### Behaviour

- **Enqueue with a key**, in the caller's transaction:
  - upsert the key row and reserve the call's sequence numbers;
  - insert the rows with their `ordering_seq`.
  - On providers that allow it, both happen in one round trip.
- **Enqueue without a key:** exactly as today. No extra statement, lock or column value.
- **Claim:** the existing predicate gains
  `AND (ordering_key IS NULL OR NOT EXISTS (earlier row with the same key and status IN (0, 1)))`. The
  `ORDER BY available_at` claim order is unchanged.
- **Retention:**
  - The maintenance service deletes key rows that have no Pending or Processing messages and have been idle longer than the
    retention period, in bounded batches.
  - If a deleted key is used again, its counter restarts. That is safe, because only Pending and Processing rows are ever
    compared.
  - Dead letters do not keep their key, because requeueing one already delivers it out of order.
- **The dispatcher does not change.**

## Consequences

**Benefits:**

- Per-key ordering on all five databases, chosen per message.
- No cost for messages without a key.

**Locking:**

- An enqueue with a key holds that key's row lock until the caller commits. Concurrent transactions for the same key wait for
  each other, which is the point.
- Two transactions that enqueue several keys in opposite orders can deadlock.
  - `EnqueueManyAsync` uses one key per call, so it cannot do this to itself.
  - Separate calls take their locks in the caller's order.
  - The database picks a deadlock victim, which gets the normal error. This will be documented with the advice to enqueue
    keys in a consistent order.

**Performance:** one message in flight per key, head-of-line blocking per key, and slower claims while one key has a large
backlog. See the cost of option A.

**Upgrades:**

- **0.4.0 needs the version 2 schema, even for applications that never use a key**, because the claim statement reads the
  new columns.
  - Applications that call `EnsureCreatedAsync` at startup, as the quick start does, are upgraded automatically.
  - Applications that apply `GetCreateScript()` with a migration tool must apply the new script before they deploy 0.4.0.
  - The changelog and the upgrade guide will say this first.
- **Rolling upgrades.** A 0.3 dispatcher does not know about keys and would deliver keyed messages out of order. All
  dispatchers must run 0.4 before any keyed message is enqueued.
  - The upgrade guide will say this.
  - 0.3 instances that only *enqueue* are safe, because the new columns are nullable.
- **Large tables.** Building the new index can block writes while it runs. That is plain `CREATE INDEX` on PostgreSQL, and an
  offline build on SQL Server editions without online indexing. The guide will show the online alternatives
  (`CREATE INDEX CONCURRENTLY`, `ONLINE = ON`).

**Collation:**

- SQL Server's default collation, and any case-insensitive collation, treats keys that differ only by case as one key.
- That makes ordering stricter, never wrong.
- This will be documented with the advice to use case-consistent keys.

### Tests that must pass before release

- **Conformance suite, on all five databases:**
  - per-key order with several concurrent workers;
  - head-of-line blocking during a retry;
  - a dead letter releases its key;
  - an expired lease keeps the order;
  - two overlapping transactions for one key are delivered in commit order;
  - rolled-back keyed messages leave no gap that blocks the key;
  - messages without a key are unaffected;
  - upgrade from a version 1 schema with existing rows;
  - `NotSupportedException` for a store without the capability.
- **Soak test:**
  - a new invariant: per key, first deliveries reach the sink in sequence order;
  - a 5 to 6 hour run on each database with the usual worker kills and dropped sessions;
  - the stuck-key claim-latency measurement.

### Not in scope (possible later work)

- Delivering several messages of one key in a single claim, sequentially (more throughput for hot keys).
- A "dead letters block their key" policy.
- Global ordering.
- Multiple delivery handlers.
- An EF Core integration.

## Implementation notes (2026-11-29)

The providers differ in SQL and behave identically, as the conformance suite checks.

- **PostgreSQL.**
  - The keyed insert is one statement. A data-modifying CTE upserts the key rows in sorted order (`ON CONFLICT DO UPDATE`
    reads the latest committed `last_seq` after a lock wait) and inserts the rows with their sequence numbers.
  - The claim's `NOT EXISTS` uses the partial ordering index.
- **SQL Server.**
  - The keyed insert is an `UPDATE`, then `INSERT` loop per key, in sorted order, inside the insert's transaction.
  - The key table's primary key uses `IGNORE_DUP_KEY = ON`, so the loser of a race on a new key gets an informational
    message, not an error. `MERGE ... HOLDLOCK` was rejected: its key-range lock made the first use of *unrelated* new keys
    wait for open transactions.
  - The claim's head check reads with `READCOMMITTEDLOCK`. See the amendment in ADR 0002.
- **Oracle.**
  - The keyed insert is one anonymous PL/SQL block. A `reserve` procedure does `UPDATE ... RETURNING`, or an `INSERT` that
    retries on `DUP_VAL_ON_INDEX`, per key in sorted order.
  - The head check uses a function-based index on `CASE WHEN STATUS IN (0, 1) THEN ORDERING_KEY END` and `ORDERING_SEQ`.
- **MySQL and MariaDB.**
  - The keyed insert uses `INSERT ... ON DUPLICATE KEY UPDATE` per key in sorted order, then one multi-row insert that reads
    the reserved range.
  - The head check uses an indexed virtual column, `head_key`.
  - **An extra re-check in the leasing `UPDATE`.** InnoDB's locking read returns the latest committed rows, but the
    `NOT EXISTS` subquery reads the statement's snapshot. Without the re-check, an earlier row committed just before the
    claim could be missed.
- **Without a caller transaction.** A keyed enqueue runs in DbRelay's own short transaction on SQL Server and MySQL. It is a
  single atomic statement on PostgreSQL and Oracle.
  - On SQL Server that transaction runs at the session's current isolation level. Setting one would stay on the caller's
    connection afterwards.
  - On MySQL it is READ COMMITTED (`SET TRANSACTION` applies to the next transaction only), except with a statement-based
    binary log (MY-05).

## Verification (2026-11-30)

- **CI.** Run 46273330952 (commit `47580d9`) passed on every job: the four target frameworks against PostgreSQL 17, SQL
  Server 2022, Oracle 23ai and MySQL 8.4, plus the compatibility jobs (PostgreSQL 15, 16 and 18; SQL Server 2019 and 2025;
  Oracle 21c XE; MySQL 8.0 and 9; MariaDB 10.11, 11.4 and 11.8). The next commit changed only the soak workflow.
- **Soak.** A 5 h 20 min run on each of the five databases (commit `60021a9`, GitHub Actions) passed 11/11 invariants with 0
  lost messages, including the two ordering invariants: 0 sequence gaps, and 0 first deliveries out of order among about
  19,000 delivered keyed messages per run, under about 310 hard kills and 280 session-kill rounds each. See
  [docs/soak](../soak/README.md).
- **Stuck-key cost.** Measured and documented as a known trade-off (above, and `docs/ordering.md`). Option B is the way to
  remove it if it matters in practice.

## Owner decisions (2026-11-29)

1. **Dead-letter policy: a dead-lettered message releases its key.** The system keeps moving, and the dead letter stays visible
   to operators. Blocking the key until the dead letter is requeued was rejected: one bad message would stall its entity
   until a person acts.
2. **Name: `OrderingKey`**, the term Google Pub/Sub uses. Rejected: `PartitionKey` (Kafka-like, but it suggests partitions
   DbRelay does not have) and `GroupId` (like SQS FIFO's `MessageGroupId`).
