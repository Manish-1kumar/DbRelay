using System.Diagnostics;
using System.Globalization;
using System.Text;
using DbRelay.Storage;
using Microsoft.Extensions.DependencyInjection;

namespace DbRelay.Benchmarks;

/// <summary>
/// ADR 0007: what a claim costs when keyed messages wait behind a stuck key. Each scenario fills a fresh schema, then times
/// repeated claims of one batch; every claimed batch is released straight away, so the table stays the same between claims.
/// </summary>
public static class OrderingClaimBenchmark
{
    private sealed record Payload(int N);

    public static async Task<string> RunAsync(Provider provider, int backlog, int batch, int claims)
    {
        var sb = new StringBuilder();
        sb.AppendLine(CultureInfo.InvariantCulture, $"### {provider}: claim latency, batch {batch}, {claims} claims per scenario, {backlog:N0} rows per group");
        sb.AppendLine();
        sb.AppendLine("| Scenario | Due rows | Median | p95 | Rows claimed per claim |");
        sb.AppendLine("|---|---|---|---|---|");

        sb.AppendLine(await MeasureAsync(provider, "No keys (baseline)", backlog, batch, claims, stuckFollowers: 0, distinctKeys: 0));
        sb.AppendLine(await MeasureAsync(provider, $"Plus one stuck key with {backlog:N0} waiting messages, claimed first", backlog, batch, claims, stuckFollowers: backlog, distinctKeys: 0));
        sb.AppendLine(await MeasureAsync(provider, $"Plus {backlog:N0} keys with one message each", backlog, batch, claims, stuckFollowers: 0, distinctKeys: backlog));
        return sb.ToString();
    }

    private static async Task<string> MeasureAsync(Provider provider, string name, int unkeyed, int batch, int claims, int stuckFollowers, int distinctKeys)
    {
        var schema = Databases.NewSchema("ordbench");
        await using var sp = await Databases.CreateSchemaAsync(provider, schema);
        try
        {
            var outbox = sp.GetRequiredService<IOutbox>();
            var store = sp.GetRequiredService<IOutboxStore>();
            var batchStore = (IOutboxBatchStore)store;

            if (stuckFollowers > 0)
            {
                // The key's first message is not due for an hour (as if waiting for a retry); its followers are due first.
                await outbox.EnqueueStandaloneAsync(new Payload(-1), new EnqueueOptions { OrderingKey = "stuck", Delay = TimeSpan.FromHours(1) });
                await EnqueueInChunksAsync(outbox, stuckFollowers, new EnqueueOptions { OrderingKey = "stuck" });
            }

            for (var i = 0; i < distinctKeys; i++)
            {
                await outbox.EnqueueStandaloneAsync(new Payload(i), new EnqueueOptions { OrderingKey = $"k{i}" });
            }

            await EnqueueInChunksAsync(outbox, unkeyed, options: null);

            // Warm up plans and caches.
            for (var i = 0; i < 3; i++)
            {
                await ClaimAndReleaseAsync(store, batchStore, batch);
            }

            var times = new List<double>(claims);
            var claimedCounts = new List<int>(claims);
            for (var i = 0; i < claims; i++)
            {
                var (ms, count) = await ClaimAndReleaseAsync(store, batchStore, batch);
                times.Add(ms);
                claimedCounts.Add(count);
            }

            times.Sort();
            var median = times[times.Count / 2];
            var p95 = times[Math.Min(times.Count - 1, (int)(times.Count * 0.95))];
            var due = unkeyed + stuckFollowers + distinctKeys;
            return string.Create(CultureInfo.InvariantCulture, $"| {name} | {due:N0} | {median:F1} ms | {p95:F1} ms | {claimedCounts.Min()}-{claimedCounts.Max()} |");
        }
        finally
        {
            await Databases.DropSchemaAsync(provider, schema);
        }
    }

    private static async Task EnqueueInChunksAsync(IOutbox outbox, int count, EnqueueOptions? options)
    {
        const int Chunk = 500;
        for (var done = 0; done < count; done += Chunk)
        {
            var size = Math.Min(Chunk, count - done);
            var messages = Enumerable.Range(done, size).Select(n => new Payload(n)).ToList();
            foreach (var message in messages)
            {
                await outbox.EnqueueStandaloneAsync(message, options);
            }
        }
    }

    private static async Task<(double Ms, int Count)> ClaimAndReleaseAsync(IOutboxStore store, IOutboxBatchStore batchStore, int batch)
    {
        var token = Guid.NewGuid();
        var stopwatch = Stopwatch.StartNew();
        var claimed = await store.ClaimAsync(new ClaimRequest(batch, TimeSpan.FromMinutes(5), token, "ordering-benchmark"), CancellationToken.None);
        var ms = stopwatch.Elapsed.TotalMilliseconds;
        if (claimed.Count > 0)
        {
            await batchStore.ReleaseBatchAsync(claimed.Select(m => new OutboxAcknowledgement(m.Id, token)).ToList(), CancellationToken.None);
        }

        return (ms, claimed.Count);
    }
}
