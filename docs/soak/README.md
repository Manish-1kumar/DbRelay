# Soak and chaos test results

The harness is `tests/DbRelay.Soak`. One coordinator process does the following:

- runs producers that commit (and roll back 20% of) business transactions containing outbox messages;
- starts several worker processes, each running a DbRelay dispatcher;
- applies chaos while the load runs;
- after a drain, checks the invariants against the database.

The chaos is:

- hard-killing workers every 20–60 s (70%);
- stopping workers gracefully (30%);
- terminating every worker database session every 45–90 s.

Worker `w0` is never killed, so its memory, threads and handles can be tracked over the whole run.

```powershell
dotnet run -c Release --project tests/DbRelay.Soak -- coordinator --provider PostgreSql --minutes 120 --workers 3 --rate 40 --report soak.md
```

Soaks also run on GitHub Actions (`.github/workflows/soak.yml`, whose `provider` input picks Oracle, PostgreSQL or SQL Server, and `soak-mysql.yml`, whose `image` input picks MySQL or MariaDB), with the database in a service
container. GitHub limits a job to 6 hours, so their load phase is 5 h 20 min. For Oracle and MySQL, workers connect as a throwaway
database user whose sessions the chaos loop kills.

The connection strings come from `DBRELAY_TEST_POSTGRES` / `DBRELAY_TEST_SQLSERVER`. Each run uses its own `soak_*` schema and
drops it afterwards (pass `--keep` to keep it).

## Runs

| Date | Provider | Duration | Messages committed | Hard kills / graceful stops | Sessions terminated | Lost | Duplicates | p99 latency | Result | Report |
|---|---|---|---|---|---|---|---|---|---|---|
| 2026-11-22 | PostgreSQL 17.5 | 2 h | 300,378 | 112 / 53 | 3,175 | 0 | 1 | 859 ms | **PASS 9/9** | [report](2026-11-22-postgresql-120min.md) |
| 2026-11-22 | SQL Server 2022 Express | 1 h | 141,024 | 49 / 31 | 1,130 | 0 | 6 | 767 ms | **PASS 9/9** | [report](2026-11-22-sqlserver-60min.md) |
| 2026-11-22 | PostgreSQL 17.5 (BA fixes) | 30 min | 76,624 | 26 / 16 | 778 | 0 | 0 | 808 ms | **PASS 9/9** | [report](2026-11-22-postgresql-30min-fixed.md) |
| 2026-11-22 | SQL Server 2022 Express (0.2 backlog) | 30 min | 67,544 | 30 / 13 | 514 | 0 | 0 | 861 ms | **PASS 9/9** | [report](2026-11-22-sqlserver-30min-0.2-backlog.md) |
| 2026-11-22 | PostgreSQL 17.5 (0.2 backlog) | 30 min | 71,522 | 29 / 15 | 831 | 0 | 0 | 1,397 ms | **PASS 9/9** | [report](2026-11-22-postgresql-30min-0.2-backlog.md) |
| 2026-11-27 | PostgreSQL 17 (0.2.0 code) | 6 h | 37,262 (+9,121 rolled back) | 354 / 147 | 5,659 | 0 | 2 | 1,353 ms | **PASS 9/9** | [report](2026-11-27-postgresql-360min.md) |
| 2026-11-27 | SQL Server 2022 Express (0.2.0 code) | 6 h | 35,919 (+9,289 rolled back) | 351 / 154 | 3,639 | 0 | 8 | 2,698 ms | **PASS 9/9** | [report](2026-11-27-sqlserver-360min.md) |
| 2026-11-27 | Oracle 23ai Free (GitHub Actions) | 5 h 20 min | 38,797 (+9,909 rolled back) | 337 / 121 | 5,130 | 0 | 0 | 349 ms | **PASS 9/9** | [report](2026-11-27-oracle-320min.md) |
| 2026-11-27 | MySQL 8.4 (GitHub Actions, before the MySQL review fixes) | 5 h 20 min | 39,218 (+9,637 rolled back) | 311 / 147 | 2,406 | 0 | 1 | 341 ms | **PASS 9/9** | [report](2026-11-27-mysql-320min-pre-review.md) |
| 2026-11-27 | MySQL 8.4 (GitHub Actions, reviewed code) | 5 h 20 min | 39,101 (+10,020 rolled back) | 318 / 135 | 2,590 | 0 | 0 | 350 ms | **PASS 9/9** | [report](2026-11-27-mysql-320min.md) |
| 2026-11-28 | MariaDB 11.8.9 (GitHub Actions, 0.3.0 code) | 5 h 20 min | 39,238 (+10,126 rolled back) | 311 / 131 | 2,401 | 0 | 0 | 342 ms | **PASS 9/9** | [report](2026-11-28-mariadb-320min.md) |
| 2026-11-29 | PostgreSQL 17.12 (GitHub Actions, 0.4.0 ordering code) | 5 h 20 min | 39,317 (+9,580 rolled back) | 306 / 132 | 3,193 | 0 | 0 | 903 ms | **PASS 11/11** | [report](2026-11-29-postgresql-320min.md) |
| 2026-11-29 | SQL Server 2022 Developer (GitHub Actions, 0.4.0 ordering code) | 5 h 20 min | 39,073 (+10,093 rolled back) | 313 / 138 | 1,980 | 0 | 0 | 609 ms | **PASS 11/11** | [report](2026-11-29-sqlserver-320min.md) |
| 2026-11-29 | Oracle 23ai Free (GitHub Actions, 0.4.0 ordering code) | 5 h 20 min | 39,452 (+9,858 rolled back) | 312 / 138 | 4,450 | 0 | 0 | 661 ms | **PASS 11/11** | [report](2026-11-29-oracle-320min.md) |
| 2026-11-29 | MySQL 8.4.13 (GitHub Actions, 0.4.0 ordering code) | 5 h 20 min | 39,088 (+9,676 rolled back) | 320 / 131 | 2,527 | 0 | 3 | 825 ms | **PASS 11/11** | [report](2026-11-29-mysql-320min.md) |
| 2026-11-29 | MariaDB 11.8.10 (GitHub Actions, 0.4.0 ordering code) | 5 h 20 min | 39,422 (+9,962 rolled back) | 309 / 146 | 1,888 | 0 | 0 | 620 ms | **PASS 11/11** | [report](2026-11-29-mariadb-320min.md) |

The 2026-11-29 runs use the 0.4.0 per-key ordering code (ADR 0007). About half of their transactions use one of 40 ordering
keys, and they check two more invariants: each key's sequence is gap-free, and each key's first deliveries reached the sink in
sequence order.

From 2026-12-01 the soak also checks a twelfth invariant (issue #10). The handler is an idempotent consumer: in one
transaction it writes its sink row, records the message ID and applies its effect (a counter) only for a new ID. The invariant
is that the effects equal the distinct delivered messages, however many duplicate deliveries there were.

After the pre-release review fixes (KO-01 to KO-13, commit `fa66048`), a 20-minute soak on each of the five databases passed
11/11 on 2026-12-01. Each run committed 2,426 to 2,645 messages, with 17 to 22 hard kills, and had 0 lost, 0 out of order and 0
unexpected errors. The GitHub Actions runs are 46556859271 (PostgreSQL), 46556863936 (SQL Server), 46556868781 (Oracle),
46556874324 (MySQL 8.4) and 46556879291 (MariaDB 11.8).

With the destination backlog and the idempotent consumer (commit `d90550c`), a 20-minute soak on each of the five databases
passed 12/12 on 2026-12-04. Each run committed 2,460 to 2,567 messages, with 15 to 22 hard kills, and had 0 lost, 0 out of
order and 0 unexpected errors. None of these runs had a duplicate delivery, so the effects invariant never had to absorb one.
The crash test `An_effect_committed_before_a_crash_is_applied_once_when_the_message_is_redelivered` covers that path. The
GitHub Actions runs are 47299166921 (PostgreSQL), 47299172418 (SQL Server), 47299178051 (Oracle), 47299184553 (MySQL 8.4) and
47299189596 (MariaDB 11.8).

The "0.2 backlog" runs use the code after these changes:
- the payload budgets (CR-18);
- the multi-row PostgreSQL insert;
- bounded batch leadership (BA-05);
- the SQL Server deadlock fixes (BA-07).

In every run, the long-lived worker's memory, threads and handles stayed flat. No unexpected errors (event 1011) were logged.

The PostgreSQL and SQL Server runs up to 2026-11-27 were on one Windows 10 laptop, with the databases on the same machine; the other runs were on GitHub-hosted runners. Delivery is at-least-once, so the duplicate
deliveries in the reports are expected. They come from workers killed between the handler finishing and its acknowledgement
being written. They are not failures.

The maximum latency (10.3–13.4 s) is a message held by a hard-killed worker. It is claimed again only after its 10 s lease
expires, which is the designed recovery path.

Code version: the 2-hour PostgreSQL run used the batched-acknowledgement build **before** the BA review fixes
(`CODE_REVIEW_REPORT.md`, BA-01..BA-12). Those fixes include BA-03, which changed both providers' batch statements to return
(id, token) pairs. The runs listed after it use the fixed code.
