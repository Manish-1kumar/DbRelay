# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html). Before 1.0, minor versions may contain breaking changes.

## [Unreleased]

### Changed

- Docs links, package metadata and the security policy now use the `leonix-dev` organization at
  https://github.com/leonix-dev/dbrelay.

### Fixed

- **MySQL/MariaDB: error 1020 is retried up to 10 times in DbRelay's own transactions** (was 3). Under MariaDB 11.8 snapshot
  isolation, a claim can hit "Record has changed since last read" repeatedly while enqueues and idle-key cleanup keep
  committing changes to the rows it reads.

## [0.4.1] - 2026-12-05

EF Core on every database: a runnable sample, tests on PostgreSQL, SQL Server, Oracle, MySQL and MariaDB, and two fixes to
the EF Core guide. **The library code is unchanged from 0.4.0**, so there is nothing to migrate and no schema change. Package
validation against 0.4.0 passes for every package.

### Added

- **EF Core sample** (`samples/EfCore.Sample`). An ASP.NET Core minimal API in which EF Core saves an order and DbRelay
  enqueues its message in the transaction EF Core began. See [docs/efcore.md](docs/efcore.md).
- **EF Core tests on every database.** Besides PostgreSQL, EF Core sharing is now tested on SQL Server
  (`Microsoft.EntityFrameworkCore.SqlServer` 10), Oracle (`Oracle.EntityFrameworkCore` 10) and MySQL/MariaDB (Pomelo, EF Core
  9), both ways round, with a commit and a rollback. On SQL Server, a test also forces a retry inside a retrying execution
  strategy. These are test dependencies only; the DbRelay packages still don't depend on EF Core.

### Fixed

- **docs/efcore.md: the retrying execution strategy example.** It called plain `SaveChangesAsync()` inside the strategy. After
  a failed attempt, the retry would then enqueue the message again without inserting the order, so the message could commit
  without its order. The example now saves with `acceptAllChangesOnSuccess: false` and accepts the changes after the commit.
  The new SQL Server test fails with the old example.
- **docs/efcore.md: Pomelo's connection string settings.** Pomelo requires `AllowUserVariables=True;UseAffectedRows=False`.
  It adds them to a connection it opens itself, but it throws on a connection the application has already opened. The guide
  now says to add both settings in that case. DbRelay works with them; the MySQL tests run its enqueue and its dispatcher
  with them.

### Changed

- **Package validation** now compares every package with 0.4.0, `DbRelay.MariaDb` included. Before, the baseline was 0.3.0,
  and `DbRelay.MariaDb` had none.

## [0.4.0] - 2026-12-04

The changes are listed below:
- per-key ordering on every provider;
- a backlog view per destination;
- an end-to-end demonstration of idempotent consumers;
- an EF Core guide;
- the `DbRelay.MariaDb` package.

**Read the upgrade notes first:** 0.4.0 needs schema version 2. `EnsureCreatedAsync()` upgrades the schema in place.
The public API changes are additive. 0.3.0 code compiles unchanged, and package validation against 0.3.0 passes.

### Upgrade notes

- **Schema version 2 is required, even without ordering keys**, because the claim statement reads the new columns.
  - `EnsureCreatedAsync()` upgrades a version 1 schema in place. It only adds objects and keeps every row.
  - If you apply `GetCreateScript()` with a migration tool, apply the new script before you deploy.
  - Upgrade every dispatcher before you enqueue messages with an ordering key.
  - **On a large or busy table, prepare the schema yourself before you deploy:** add the two columns, then build the index
    online. The upgrade inside `EnsureCreatedAsync` can exceed its command timeout.
  - See [docs/ordering.md](docs/ordering.md#upgrading-from-03-or-earlier).

### Added

- **Per-key ordering** (ADR 0007), on every provider.
  - `EnqueueOptions.OrderingKey` delivers messages that share a key one at a time, in the order their transactions
    committed. Different keys and unkeyed messages are still delivered in parallel.
  - `OutboxMessage.OrderingKey`, and `OutboxMessageDetails.OrderingKey` and `OrderingSequence`.
  - A new storage capability, `IOrderedOutboxStore`. A provider without it refuses a key with `NotSupportedException`.
  - Schema version 2 adds two nullable columns, an ordering index and a `{table}_keys` table.
  - The maintenance service removes idle keys after `DeliveredRetention`, in batches with catch-up. New events: 1103 (idle
    keys deleted) and 1104 (key cleanup behind).
  - See [docs/ordering.md](docs/ordering.md).
- **Backlog per destination** (ADR 0008, issue #9). All of it is opt-in.
  - `IOutboxAdmin.GetDestinationBacklogAsync(maxDestinations)` lists each destination's due messages and how long the
    oldest has waited, oldest first. The new interface member has a default implementation, so other `IOutboxAdmin`
    implementations keep compiling.
  - `OutboxQuery.Destination` filters `QueryAsync` by destination.
  - `MaintenanceOptions.DestinationStatisticsEnabled` and `MaxDestinationsInStatistics` add the gauges
    `dbrelay.destination.due` and `dbrelay.destination.oldest_due_age`, tagged `dbrelay.destination`.
  - A new storage capability, `IOutboxDestinationBacklogStore`, implemented by every built-in provider. New event: 1105.
- **Idempotent consumers, shown end to end** (issue #10).
  - A crash test commits a consumer's effect, kills the worker before the acknowledgement, and asserts that the
    redelivered message (same ID) applies the effect once.
  - The soak harness gains a twelfth invariant: each delivered message's effect was applied exactly once, by a
    deduplicating consumer.
  - A new sample, `samples/IdempotentConsumer.Sample`.
- **EF Core guide** ([docs/efcore.md](docs/efcore.md)). EF Core, Dapper and DbRelay share one connection and transaction,
  in either direction. Tested with EF Core 10 on PostgreSQL. DbRelay itself still doesn't depend on EF Core.
- **`DbRelay.MariaDb` package.** `relay.UseMariaDb(...)` registers the `DbRelay.MySql` provider under MariaDB's own name. It
  depends on `DbRelay.MySql` and adds no other code, so the behaviour and the schema are the same. `DbRelay.MySql` still
  supports MariaDB as before. See [docs/mysql.md](docs/mysql.md#mariadb).

### Changed

- **Package tags.** Each provider package is tagged only with its own database. Before, every package was also tagged
  `postgresql` and `sqlserver`.
- **Package validation** now compares every package with 0.3.0. Before, the baseline was 0.2.0, and the Oracle and MySQL
  packages had none.

### Fixed

- **PostgreSQL: `EnsureCreatedAsync` on an up-to-date schema no longer takes table locks.** Its `CREATE INDEX IF NOT EXISTS`
  statements took their lock before checking, so every startup waited for open transactions that had written to the outbox,
  and new writers queued behind it. This affected earlier versions too. Every index and column statement now runs inside a
  catalog check.
- **MySQL: an enqueue without a transaction** no longer reports a failure when it is cancelled while its own `COMMIT` is in
  flight. Before, a caller could then retry and enqueue the same messages again with new IDs.

Found by the pre-release review of the ordering work, before any release:
- Idle-key cleanup on PostgreSQL and MySQL could delete a key whose message committed while the cleanup ran. Later
  messages of that key would then have been delivered first. Each cleanup now checks again, with a fresh snapshot, after
  locking the keys.
- On SQL Server at `SNAPSHOT` isolation, a keyed enqueue could spin until its command timeout. It now fails after a few
  tries with error 51001.

### Other

- **CI: Oracle runs in parallel jobs**, one per target framework, each with its own Oracle Free container. Run one after
  another inside the build job, the suites exceeded the job's 45-minute limit.
- **Soak runs on the 0.4.0 code.** A 5 h 20 min soak on each of PostgreSQL 17, SQL Server 2022, Oracle 23ai, MySQL 8.4 and
  MariaDB 11.8 passed 11/11 invariants with 0 lost messages and no out-of-order first delivery for any ordering key
  (`docs/soak/2026-11-29-*.md`). `soak.yml` now also runs PostgreSQL and SQL Server.
- **MariaDB soak.** A 5 h 20 min soak of the 0.3.0 `DbRelay.MySql` code on MariaDB 11.8 passed 9/9 with 0 lost messages
  (`docs/soak/2026-11-28-mariadb-320min.md`). `soak-mysql.yml` takes an `image` input, so the same workflow runs MySQL or MariaDB.

## [0.3.0] - 2026-11-27

Two new providers: Oracle, and MySQL and MariaDB. No breaking changes: 0.2.0 code compiles and runs unchanged (checked against
the published 0.2.0 packages).

### Added

- **`DbRelay.Oracle`** (ADR 0005), for Oracle Database 19c and later. Tested on Oracle 23ai Free and 21c XE; 19c is untested
  (K16).
  - API: `UseOracle(connectionString, ...)`, `UseOracle(Func<IServiceProvider, OracleConnection>, ...)` and
    `OracleOutboxOptions`.
  - Built on ODP.NET Core (`Oracle.ManagedDataAccess.Core`), which is under Oracle's license.
  - See `docs/oracle.md`.
- **`DbRelay.MySql`** (ADR 0006), for MySQL 8.0 and later (including Amazon RDS and Aurora MySQL 3) and MariaDB 10.11 and
  later. Tested on MySQL 8.0, 8.4 and 9.7 and on MariaDB 10.11, 11.4 and 11.8; RDS and Aurora are untested (K18).
  - API: `UseMySql(connectionString, ...)`, `UseMySql(Func<IServiceProvider, MySqlConnection>, ...)` and
    `MySqlOutboxOptions`.
  - Built on MySqlConnector (MIT).
  - See `docs/mysql.md`.
- **Both providers passed an independent review** (no Critical or High findings; every finding fixed, see
  CODE_REVIEW_REPORT.md) and a 5 h 20 min soak with worker kills and dropped sessions: 0 lost messages (`docs/soak/`).
- **A 6-hour PostgreSQL soak on the 0.2.0 code also passed.**
- **On-demand GitHub Actions soak workflows** for Oracle and MySQL (`soak.yml`, `soak-mysql.yml`).
- **The storage conformance suite has three optional hooks for providers:** `PrepareSchemaAsync`, `InsertOrderAsync` and
  `SchemaNameInScript`.

### Changed

- **Package validation** now compares `DbRelay.Abstractions`, `DbRelay`, `DbRelay.PostgreSql` and `DbRelay.SqlServer` with their
  0.2.0 packages.

## [0.2.0] - 2026-11-26

The SQL Server package. No breaking changes: 0.1.0 code compiles and runs unchanged.

### Added

- **The `DbRelay.SqlServer` package.** The provider shipped as source in 0.1.0. Its public API is unchanged:
  `UseSqlServer(connectionString, ...)`, `UseSqlServer(Func<IServiceProvider, SqlConnection>, ...)` and
  `SqlServerOutboxOptions`. It depends on Microsoft.Data.SqlClient 7.1.2 or later.
- CI runs the SQL Server provider suite on SQL Server 2019 and 2025 as well as 2022, with and without
  `READ_COMMITTED_SNAPSHOT`. Azure SQL Database is still not tested (K7).

### Changed

- Packing compares `DbRelay.Abstractions`, `DbRelay` and `DbRelay.PostgreSql` with their published 0.1.0 packages (package
  validation baseline), so an unintended breaking change fails the build.

## [0.1.0] - 2026-11-23

First release.

### Added

- `DbRelay.Abstractions`: `IOutbox`, `OutboxExtensions`, `EnqueueOptions`, `RawOutboxMessage`, `OutboxMessage`,
  `IMessageDeliveryHandler`, `DeliveryResult`, `IMessageSerializer`, `OutboxMessageTypeAttribute`, `IOutboxAdmin`,
  `IOutboxSchemaManager` and the query and statistics models. It has no dependencies.
- `DbRelay` engine:
  - `AddDbRelay` registration with startup-validated options (`OutboxOptions`, `DispatcherOptions`, `RetryOptions`,
    `MaintenanceOptions`);
  - a System.Text.Json serializer and logical message type names;
  - a background dispatcher with batched claims, database-clock leases, lock-token-guarded outcomes, bounded concurrency and
    graceful shutdown;
  - exponential backoff with equal jitter, handler-supplied `Retry-After`, permanent-failure classification, dead-lettering
    and requeue;
  - retention cleanup of delivered messages;
  - the `DbRelay` `ActivitySource` and `Meter`, W3C trace-context propagation from enqueue to delivery, and a health check
    (`AddHealthChecks().AddDbRelay()`).
- `DbRelay.PostgreSql`: `UsePostgreSql` with a connection string, an `NpgsqlDataSource` or a data source factory. Claims use
  `FOR UPDATE SKIP LOCKED`. Payloads are stored as `bytea`. Schema creation is explicit and idempotent, and the script is
  embedded.
- `DbRelay.SqlServer` (source only; **the NuGet package ships in 0.2.0**, following the package strategy): `UseSqlServer` with
  a connection string or a connection factory. Claims are two-phase (`UPDLOCK, READPAST, ROWLOCK`; see ADR 0002) and work with
  and without `READ_COMMITTED_SNAPSHOT`. Schema creation is explicit and idempotent, and the script is embedded. It passes the
  same conformance suite as PostgreSQL on SQL Server 2022.
- Samples: PostgreSQL minimal API, SQL Server worker, and an HTTP webhook delivery handler.
- Documentation: getting started, configuration, architecture, PostgreSQL and SQL Server guides, reliability contract with
  test traceability, troubleshooting, migrating from a hand-rolled outbox, and benchmarks.
- **Batched acknowledgements** (ADR 0003). "Delivered" outcomes and shutdown releases are written in group-commit batches when
  the storage provider supports it; both built-in providers do. Batching adds no latency: a lone acknowledgement is written
  immediately with the single-row statement. Every row is still guarded by its own lock token. It is on by default and can be
  turned off with `DispatcherOptions.BatchAcknowledgements`. Measured gains are in `docs/benchmarks.md`.
- **New storage SPI capability `IOutboxBatchStore`** with `OutboxAcknowledgement`. This is an optional interface, so existing
  `IOutboxStore` implementations keep working unchanged.
- **New metric `dbrelay.ack.batch_size`.**
- **Soak/chaos harness `tests/DbRelay.Soak`.** Producers with rollbacks, worker-process kills and graceful stops, database session
  kills, unreliable handlers, and invariant verification after a drain.

### Behaviour and limits (developed after the release candidate)

- `DbRelay.PostgreSql` depends on Npgsql 10.0.4 or later.
- **Payload budgets** (CR-18, ADR 0004).
  - `EnqueueManyAsync` rejects a call whose serialized payloads total more than 64 MiB, or more than `MaxPayloadBytes` if that
    is larger.
  - A claim stops adding messages once their payloads reach 64 MiB; the first message is always claimed. New
    `OutboxLimits.BatchPayloadBudgetBytes` and init-only `ClaimRequest.MaxPayloadBytes`; custom stores keep compiling, and
    the conformance suite checks the rule.
- PostgreSQL `EnqueueManyAsync` writes all messages with one `INSERT ... SELECT FROM unnest(...)` statement instead of one
  command per row (about 0.4 ms less per 10 messages locally; `docs/benchmarks.md`).
- **`OutboxQuery.Skip` is limited to 10,000** (CR-21); larger values throw `ArgumentOutOfRangeException`. Narrow the query
  with filters instead of paging deeper.
- PostgreSQL admin queries sort only `(created_at, id)` and then fetch the page's rows, as the SQL Server provider does. On a
  1M-row table, a page at `Skip = 10,000` went from 1.6 s with about 400 MB spilled to disk to 0.5 s in memory.
- **Batch leadership is bounded** (BA-05). A leader writes at most 4 round trips, then hands off to the oldest waiting follower
  instead of holding its delivery slot for a whole burst.
- **SQL Server:** passing `transaction: null` while the connection has a transaction in progress now fails with a message that
  says to pass that transaction (CR-11). The provider-specific behaviour itself is unchanged and documented: PostgreSQL joins
  the transaction, SQL Server rejects the call.

### Fixed before release (found by the QA and independent review passes)

- A stored row that DbRelay can't read no longer stalls its whole claim batch. Header parsing never throws, including on invalid UTF-16, and any row a provider can't map is dead-lettered as an `UnreadableRow` placeholder without calling the handler (CR-01, FU-01).
- Abandoned handlers are bounded: delivery pauses (health Degraded, gauge `dbrelay.delivery.abandoned.active`) while too many are still running (FU-02).
- A delivery interrupted by the host shutdown timeout keeps its attempt, so attempts stay bounded across forced restarts (CR-06). Shutdown is prompt even when the database blocks the claim (FU-04).
- Failure reasons containing NUL characters or split surrogate pairs are sanitised, and an outcome whose reason still cannot be
  stored is recorded with a fixed fallback reason, so a poison message is not redelivered every lease (BUG-1).
- Delivery handlers that ignore their cancellation token are abandoned after `DeliveryTimeout` plus a short grace period
  instead of holding a concurrency slot forever (CR-05).
- Schema and table names with a trailing newline are rejected (CR-02).
- The PostgreSQL statistics query uses the partial indexes instead of a full table scan, and statistics are only refreshed on
  instances that run the dispatcher (CR-03). Cleanup catches up immediately when it falls behind (CR-04).
- **SQL Server deadlocks found by a new stress test** (BA-07).
  - Two batched acknowledgements for overlapping messages, for example a stale and a current claim, could lock the id index
    in opposite orders. Items are now sent in SQL Server's `uniqueidentifier` order. PostgreSQL also uses a canonical order,
    as defence in depth.
  - The claim's payload-budget read could deadlock with a concurrent acknowledgement under READ COMMITTED. It now uses
    `READPAST`, like the rest of the claim. This regression was introduced and fixed within this release cycle.
  - Deadlock victims were always retried, but all three attempts could fail.
- The abandoned-handler count, used by the health check and the gauge, could be left permanently stale by a race. It is now a
  single atomic counter.

### Known limitations

See [KNOWN_ISSUES.md](KNOWN_ISSUES.md) and the Limitations section of the [README](README.md#limitations).

[Unreleased]: https://github.com/leonix-dev/DbRelay/compare/v0.4.1...HEAD
[0.4.1]: https://github.com/leonix-dev/DbRelay/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/leonix-dev/DbRelay/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/leonix-dev/DbRelay/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/leonix-dev/DbRelay/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/leonix-dev/DbRelay/releases/tag/v0.1.0
