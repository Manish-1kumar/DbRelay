# Implementation Tracker

Statuses: NOT STARTED · IN PROGRESS · IMPLEMENTED - NOT VERIFIED · TESTED · REVIEWED · COMPLETED · BLOCKED

"Tests (actual)" are results re-run by the principal architect (2026-11-21, all four TFMs, nothing skipped), not just what the
implementer reported.

| ID | Task | Owner | Status | Tests (actual) | Review | Limitations |
|---|---|---|---|---|---|---|
| T1.x | Environment, team setup, competitor research | Architect, research | COMPLETED | n/a | Key claims re-verified | USPTO not queried |
| T2.x | Differentiation, architecture, risks, roadmap | Architect | COMPLETED | n/a | Owner-approved (D1 amended) | |
| T3.1 | Decisions D1–D10 (ADR 0001) | Owner + architect | COMPLETED | n/a | | |
| T4.1 | Build infrastructure (CPM, per-TFM pins, warnings as errors, analyzers, MTP) | Architect | COMPLETED | 0 warnings/0 errors; `dotnet format` clean | Reviewed | SDK 11 `sln add` bug, so the slnx is maintained by hand |
| T4.2 | DbRelay.Abstractions | Architect | COMPLETED | via unit + conformance | Reviewed (CR-11 doc fix, CR-22 guard) | SPI/interface evolution (CR-24) open before 1.0 |
| T4.3 | Core: options, serializer, type registry, UUIDv7, Outbox, Admin, SPI | Architect | COMPLETED | Unit 348/348 | Reviewed; CR-01/02/12/13/14/20/22 fixed | |
| T4.4 | Storage conformance suite | Architect | COMPLETED | 37 tests × 3 configurations (PG, SQL RCSI off/on) | Reviewed; T-01/T-06 fixed | |
| T5.1 | PostgreSQL provider | postgresql-engineer | COMPLETED | 300/300 | Reviewed; CR-03 fixed | Tested on PG 17.5 only (CI matrix adds 15/16/18) |
| T6.1 | Dispatcher, retry, maintenance, health, diagnostics | Architect | REVIEWED | Unit dispatcher tests + integration | CR-04/05/06/09/10/19/25 fixed; follow-up audit in progress | |
| T7.1 | Crash recovery and dead-letter | Architect + QA | COMPLETED | Process-kill + crash-loop integration tests | Reviewed | |
| T8.1 | SQL Server provider | sqlserver-engineer | COMPLETED | 372/372 | Reviewed | K6 (one unreproduced overload failure); SQL Server 2022 Express only; package released in 0.2.0 |
| T9.1 | Integration, crash, concurrency, interruption, security tests | qa-reliability | COMPLETED | 68/68 (×2 consecutive) | Reviewed; 2 tests revised for CR-05/CR-06 | Integration suite runs on PostgreSQL only |
| T10.1 | Benchmarks | Architect | COMPLETED | `docs/benchmarks.md` | n/a | Single-machine baseline |
| T11.1 | Docs and samples | docs-devex | COMPLETED | 3 samples built and run; snippets compiled | Architect spot-check and post-fix updates | NuGet README relative links (needs the repository URL) |
| T12.1 | CI workflow, Dependabot, packaging | Architect | COMPLETED | First GitHub Actions run green: 1,140/1,140, 0 skipped; PG 15/16/18 jobs green (run 44996266454) | | |
| T13.1 | Production-readiness audit | code-reviewer | COMPLETED | 1,140 test runs after FU fixes, 0 failed | Initial review, follow-up audit (FU-01..FU-10) and resolution logs in CODE_REVIEW_REPORT.md | No independent re-audit of the FU fixes |
| T15.1 | Batched acknowledgements + `IOutboxBatchStore` (ADR 0003) | Architect | REVIEWED | Unit 416/416 (104 × 4 TFMs); conformance batch tests on PG and SQL (RCSI off/on); interleaved A/B throughput (`docs/benchmarks.md` §3) | BA review: 0 Critical/High; BA-01..BA-12 fixed or accepted; BA-02 and the lost-wake-up fix mutation-checked | BA-05 bounded hand-off and BA-07 lock stress test deferred |
| T16.1 | Soak/chaos harness and long runs | Architect | COMPLETED | PostgreSQL 2 h, SQL Server 1 h, PostgreSQL 30 min (final code): PASS 9/9 each, 0 lost (`docs/soak/`) | | Single machine; SQL Server Express |
| T14.1 | Release 0.1.0 | Architect | COMPLETED | Publish run 45692836402; installed from nuget.org and delivered end to end | | `DbRelay.SqlServer` not packed (0.2.0) |
| T20.1 | Per-key ordering (ADR 0007), all providers | Architect | COMPLETED (released in 0.4.0) | CI run 46553284684 (commit fa66048) green on every job: all four TFMs on PostgreSQL 17 (115/115), SQL Server 2022 (181/181), MySQL 8.4 (136/136) and Oracle 23ai (115/115, one job per TFM), unit 108/108 and integration 20/20, plus the compatibility jobs (PostgreSQL 15/16/18, SQL Server 2019/2025, Oracle 21c XE, MySQL 8.0/9, MariaDB 10.11/11.4/11.8). 5 h 20 min soaks on all five databases (commit 60021a9) PASS 11/11; 20-minute soaks on all five after the review fixes (commit fa66048) PASS 11/11, 0 lost, 0 out of order. Stuck-key claim benchmark (docs/benchmarks.md section 4) | Independent review 2026-11-30 (CODE_REVIEW_REPORT.md, KO-01..KO-13): 1 High (idle-key cleanup race), 4 Medium, 6 Low, 2 Info. All fixed or documented and verified in CI run 46553284684; KO-09 (a registration check for _keys name collisions) stays open | A key with a large stuck backlog slows every claim (measured, documented) |
| T20.2 | Backlog per destination (ADR 0008, issue #9), all providers | Architect | TESTED (released in 0.4.0) | CI run 47295159867 (commit d90550c) green on all 16 jobs, 0 failed, nothing skipped outside the Oracle jobs: the 3 destination conformance tests on every provider and TFM (PostgreSQL 17 118/118, SQL Server 2022 187/187, MySQL 8.4 139/139, Oracle 23ai 118/118 per TFM, Oracle 21c XE 118/118), unit 113/113 on all four TFMs (5 new), package validation against 0.3.0. CI run 47300677184 on the release commit e73807a: 16/16 jobs green | Not yet (no independent review) | Opt-in; the backlog query reads every due row. No per-destination health thresholds |
| T20.3 | Idempotent consumer shown end to end (issue #10), EF Core guide and tests | Architect | TESTED (released in 0.4.0) | CI run 47295159867: integration 21/21 on net8.0 and net9.0, 25/25 on net10.0 and net11.0 (the crash test on all four: effect committed, worker killed before the acknowledgement, redelivered, effect applied once; the 4 EF Core 10 tests on net10.0 and net11.0). 20-minute soaks on all five databases (commit d90550c, 2026-12-04) PASS 12/12, 0 lost, 0 out of order (`docs/soak/README.md`). Sample run: 3 orders, 4 deliveries, 3 invoices | Not yet (no independent review) | In 0.4.0, EF Core covered on PostgreSQL only (every database since T22.1). The 20-minute soaks had no duplicate delivery, so the dedupe path is proven by the crash test, not by the soak |
| T21.1 | Release 0.4.0 | Architect | COMPLETED | Publish run 47303995226 (tag v0.4.0 on 41d13dd): 7 packages and 7 symbol packages pushed, including the new `DbRelay.MariaDb`. A fresh net8.0 project restored all 7 from nuget.org only (private package cache), ran on .NET 8.0.34, registered every provider and produced each schema version 2 script; no database contacted. CI run 47303914116 on 41d13dd green. GitHub release v0.4.0 created | | |
| T22.1 | EF Core sample (`samples/EfCore.Sample`) and EF Core tests on every database (PR #11, merged as f3bd37c) | Architect | TESTED (released in 0.4.1) | CI run 47382187805 (commit 768cae0) green on all 16 jobs, 0 failed. EF Core tests ran on: SQL Server 2019, 2022 and 2025 (193/193 each, 6 EF Core tests); Oracle 23ai on net10.0 and net11.0 and 21c XE (122/122 each, 4 EF Core); MySQL 8.0, 8.4 and 9 and MariaDB 10.11, 11.4 and 11.8 (144/144 each, 5 EF Core); PostgreSQL 15 to 18 (integration 25/25, 4 EF Core). Local: SQL Server Express 6/6 on net10.0 and net11.0, full SQL Server suite 193/193; sample run on PostgreSQL 17.5 (2 orders, both delivered at attempt 1). Mutation checks: enqueuing outside the shared transaction fails both rollback tests; plain `SaveChangesAsync()` in the retry test fails it | Not yet (no independent review) | EF Core tests run only where the EF Core provider does: EF Core 10 (PostgreSQL, SQL Server, Oracle) on net10.0 and net11.0; Pomelo (EF Core 9) on all four TFMs. Pomelo has no EF Core 10 release. The first CI run (47375777636) found Pomelo's connection-string requirement (B6) |
| T23.1 | Release 0.4.1 | Architect | COMPLETED | Release commit e83e87f: CI run 47399885925 green on all 16 jobs before tagging. Publish run 47403355184 (tag v0.4.1 on e83e87f): 7 packages and 7 symbol packages pushed. A fresh net8.0 project restored all 7 from nuget.org only (private package cache), ran on .NET 8.0.34, reported 0.4.1+e83e87f for every assembly, registered every provider and produced each schema script; no database contacted. GitHub release v0.4.1 created | | Library code unchanged from 0.4.0; package validation against 0.4.0 passes for every package, DbRelay.MariaDb included |
| T19.1 | MySQL and MariaDB provider (ADR 0006) | Architect | COMPLETED (released in 0.3.0) | CI run 45896739857 (after the review fixes): MySQL 8.4 on 4 TFMs, MySQL 8.0, 9.7.4, MariaDB 10.11, 11.4 and 11.8.9 at 100/100 each; 2,164/2,164 overall, 0 skipped. MySQL soak on the reviewed code 5 h 20 min PASS 9/9 (run 45900320565: 39,101 messages, 318 hard kills, 2,590 sessions terminated, 0 lost, 0 duplicates; worker memory plateaued at 134 MB). MariaDB 11.8.9 soak on the 0.3.0 code 5 h 20 min PASS 9/9 (run 46097964483, 2026-11-28: 39,238 messages, 311 hard kills, 2,401 sessions terminated, 0 lost, 0 duplicates; memory plateaued at 135 MB) | Independent review: 0 Critical/High; MY-01..MY-16 fixed (MY-15 documented); two more CI rounds fixed what the fixes broke | Not packed until its release is approved; RDS and Aurora untested (K18); CI only (no local MySQL) |
| T18.1 | Oracle provider (ADR 0005) | Architect | COMPLETED (released in 0.3.0) | CI run 45872607007: Oracle 23ai Free 82/82 on 4 TFMs, Oracle 21c XE 82/82, overall 1,720/1,720, 0 skipped. Two CI rounds fixed a full-scan claim plan (now hinted) and an ORA-04020 deadlock on concurrent schema creation (now retried) | Independent review: 0 Critical/High; OR-01..OR-13 all fixed (CODE_REVIEW_REPORT.md resolution log). CI run 45879874524: Oracle 92/92 on 4 TFMs (23ai) and 21c XE, 1,760/1,760 overall, 0 skipped. Oracle soak 5 h 20 min PASS 9/9 (run 45883820051: 38,797 messages, 337 hard kills, 5,130 sessions terminated, 0 lost, 0 duplicates) | Not packed until its release is approved; 19c untested (K16); no local Oracle (no Docker on the dev machine), CI only |
| T17.1 | 0.2.0: `DbRelay.SqlServer` package, 0.1.0 package-validation baseline, SQL Server 2019/2025 CI jobs | Architect | TESTED | Local: build 0 warnings; 4 packages packed; baseline validation mutation-checked (a removed public member fails the pack). PR #1 CI run 45740606055: 1,392/1,392, 0 skipped; SQL Server 2019 (15.0.4510.2) and 2025 (17.0.5065.9) provider suites 122/122 each, 0 skipped | | Azure SQL untested (K7) |

## Bugs found and fixed

| ID | Found by | Description | Status |
|---|---|---|---|
| B1 | postgresql-engineer (conformance) | Bulk requeue/delete could exceed maxCount (subquery re-scan) | Fixed |
| B2 | postgresql-engineer | Conformance base lacked logging, so ValidateOnBuild failed | Fixed |
| B3 | Architect self-review | Busy dispatcher reported as stalled by the health check | Fixed |
| B4 | sqlserver-engineer (plans) | Proposed single-statement SQL Server claim locked every due row | Fixed by design change (ADR 0002) |
| B5 | Architect (SQL Server EF Core retry test, T22.1) | docs/efcore.md: the retrying execution strategy example used plain `SaveChangesAsync()`, so a retry could commit the message without its order | Fixed (docs; the test fails with the old example) |
| B6 | CI run 47375777636 (T22.1) | docs/efcore.md did not say that Pomelo needs `AllowUserVariables=True;UseAffectedRows=False` on a connection the application opens | Fixed (docs and tests) |
| BUG-1 | qa-reliability | Unstorable error text (NUL or split surrogate) left poison messages redelivered every lease | Fixed |
| CR-01 | code-reviewer | One malformed stored row stalled its claim batch forever (High) | Fixed |
| CR-02..05, T-01 | code-reviewer | Medium findings | Fixed |
| T-06 | code-reviewer | Mojibake test literals (architect's PowerShell 5.1 edits) | Fixed |

## File ownership

| Path | Owner |
|---|---|
| src/DbRelay.Abstractions, src/DbRelay | principal-architect / core-developer / dispatcher-engineer |
| src/DbRelay.PostgreSql, tests/DbRelay.PostgreSql.Tests | postgresql-engineer |
| src/DbRelay.SqlServer, tests/DbRelay.SqlServer.Tests | sqlserver-engineer |
| tests/DbRelay.Storage.Conformance | principal-architect |
| tests/DbRelay.IntegrationTests, tests/DbRelay.CrashWorker, TEST_REPORT.md | qa-reliability (architect revised two tests and appended an addendum after review fixes) |
| README, docs (guides), samples, CHANGELOG, CONTRIBUTING | docs-devex (architect updated for post-review behaviour changes) |
| CODE_REVIEW_REPORT.md | code-reviewer (architect appended the resolution log only) |
| docs/decisions, architecture docs, benchmarks, CI | principal-architect |
