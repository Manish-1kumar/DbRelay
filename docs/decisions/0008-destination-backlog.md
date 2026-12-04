# ADR 0008: Backlog age per destination

- **Status:** Accepted
- **Date:** 2026-12-01
- **Deciders:** owner (issue #9, "go ahead fix both"); principal architect (design)

## Context

`dbrelay.messages.oldest_due_age` and the health check's `MaxOldestDueAge` report one number for the whole outbox. In an order
flow, one slow downstream system, for example the confirmation sender, can fall behind while the outbox as a whole looks
healthy. Support needs to know how long customers have been waiting for one kind of message, and which destination is stuck
(issue #9, raised in feedback on the announcement).

Messages already carry an optional `Destination` (`EnqueueOptions.Destination`, at most 512 characters), set by the
application. The column is not indexed.

## Decision

All of it is **opt-in**. Nothing changes for an application that doesn't enable it.

### Public API (additive)

- **`OutboxQuery.Destination`:** an exact-match filter for `IOutboxAdmin.QueryAsync`.
  - An empty string is rejected. Oracle stores an empty string as `NULL` (K17), so "empty" would match differently by
    provider.
  - Messages without a destination are not matched by this filter.
- **`IOutboxAdmin.GetDestinationBacklogAsync(int maxDestinations = 50, CancellationToken)`:** returns
  `IReadOnlyList<OutboxDestinationBacklog>`, with the destination whose oldest due message is oldest first.
  - Each `OutboxDestinationBacklog` has `Destination` (`null` for messages without one), `Due` and `OldestDueAge`.
  - The new interface member has a default implementation that throws `NotSupportedException`, so other implementations of
    `IOutboxAdmin` keep compiling. DbRelay's own implementation overrides it.
- **`MaintenanceOptions.DestinationStatisticsEnabled`:** default `false`. When it is on (and `StatisticsInterval` is set),
  each statistics refresh also reads the backlog per destination.
- **`MaintenanceOptions.MaxDestinationsInStatistics`:** 1 to 1000, default 50. It caps metric cardinality, because
  `Destination` is free-form text set by the application.

### Metrics

Two observable gauges, tagged `dbrelay.destination` (the destination, or `""` for messages without one):

| Gauge | Unit | Value |
|---|---|---|
| `dbrelay.destination.due` | `{message}` | Due messages of the destination |
| `dbrelay.destination.oldest_due_age` | `s` | Age of its oldest due message, since it became due |

- The existing gauges are unchanged.
- A destination with nothing due stops reporting, which shows up as a gap in its series.

### Definition of "due"

The same as the existing `OldestDueAge`: Pending or Processing, and claimable now, meaning `available_at` <= the database's
current time. Scheduled messages, messages waiting for a retry, and messages under a live lease are not counted.

### Storage SPI (ADR 0003 pattern)

- **New capability `DbRelay.Storage.IOutboxDestinationBacklogStore`:** one method,
  `GetDestinationBacklogAsync(maxDestinations, ct)`.
- **All four built-in providers implement it.** Each uses one statement:
  - a `GROUP BY destination` over the due rows;
  - ordered by the oldest `available_at`, and limited to `maxDestinations`;
  - reading the existing claim index, a filtered or partial index (or a generated column on MySQL, a function-based index
    on Oracle);
  - with `READPAST` on SQL Server, as the statistics query uses.
- **Without the capability:**
  - `GetDestinationBacklogAsync` throws `NotSupportedException`.
  - The maintenance service logs warning event 1105 once and reports no destination gauges.

### Not in this version

- **Per-destination health-check thresholds.** Alert on the gauge in the metrics system instead.
- **An index on `destination`.** The query reads only due rows, through the claim index. Add an index only if
  measurements show it is needed.

## Consequences

- **Cost:** when enabled, one more statement per statistics refresh (1 minute by default). It reads every due row, so the
  cost grows with the backlog. This is why it is off by default and capped by `MaxDestinationsInStatistics`.
- **Tests:** conformance tests cover grouping, ordering, the cap, the due definition (scheduled and delivered messages are
  excluded) and the destination filter, on every provider. Unit tests cover options validation and the unsupported-store
  behaviour.
