using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using DbRelay.Configuration;
using DbRelay.Diagnostics;
using DbRelay.Tests.Fakes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace DbRelay.Tests;

/// <summary>ADR 0008 (issue #9): the destination backlog in the admin API, its options and the destination gauges.</summary>
public sealed class DestinationBacklogTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static ServiceProvider Build(InMemoryOutboxStore store) =>
        new ServiceCollection()
            .AddLogging()
            .AddDbRelay(relay =>
            {
                relay.UseStorage(_ => store);
                relay.DisableDispatcher();
            })
            .BuildServiceProvider();

    [Fact]
    public void Options_are_validated()
    {
        var validator = new MaintenanceOptionsValidator();
        Assert.True(validator.Validate(null, new MaintenanceOptions { DestinationStatisticsEnabled = true }).Succeeded);
        Assert.True(validator.Validate(null, new MaintenanceOptions { MaxDestinationsInStatistics = 0 }).Failed);
        Assert.True(validator.Validate(null, new MaintenanceOptions { MaxDestinationsInStatistics = 1001 }).Failed);
        Assert.True(validator.Validate(null, new MaintenanceOptions { DestinationStatisticsEnabled = true, StatisticsInterval = null }).Failed);
        Assert.True(validator.Validate(null, new MaintenanceOptions { DestinationStatisticsEnabled = false, StatisticsInterval = null }).Succeeded);
    }

    [Fact]
    public async Task The_admin_api_validates_its_arguments_and_needs_a_store_that_supports_it()
    {
        await using var services = Build(new InMemoryOutboxStore()); // does not implement IOutboxDestinationBacklogStore
        var admin = services.GetRequiredService<IOutboxAdmin>();

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => admin.GetDestinationBacklogAsync(0, Ct));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => admin.GetDestinationBacklogAsync(1001, Ct));
        var unsupported = await Assert.ThrowsAsync<NotSupportedException>(() => admin.GetDestinationBacklogAsync(10, Ct));
        Assert.Contains("IOutboxDestinationBacklogStore", unsupported.Message, StringComparison.Ordinal);

        await Assert.ThrowsAsync<ArgumentException>(() => admin.QueryAsync(new OutboxQuery { Destination = string.Empty }, Ct));
        Assert.Empty(await admin.QueryAsync(new OutboxQuery { Destination = new string('d', 513) }, Ct)); // longer than any stored one
    }

    [Fact]
    public async Task The_admin_api_returns_the_store_backlog()
    {
        var store = new InMemoryOutboxStoreWithDestinations();
        store.Add(destination: "billing");
        store.Add(destination: "billing");
        store.Add(destination: "email");
        store.Add();
        await using var services = Build(store);

        var backlog = await services.GetRequiredService<IOutboxAdmin>().GetDestinationBacklogAsync(10, Ct);
        Assert.Equal(["billing", "email", null], backlog.Select(b => b.Destination));
        Assert.Equal([2L, 1L, 1L], backlog.Select(b => b.Due));
    }

    [Fact]
    public async Task Other_admin_implementations_keep_compiling_and_report_not_supported()
    {
        // The new interface member has a default implementation (ADR 0008), so adding it did not break implementers.
        IOutboxAdmin custom = new MinimalAdmin();
        await Assert.ThrowsAsync<NotSupportedException>(() => custom.GetDestinationBacklogAsync(cancellationToken: Ct));
    }

    [Fact]
    public async Task Destination_gauges_report_each_destination_when_enabled()
    {
        var marker = "billing-" + Guid.NewGuid().ToString("N")[..8]; // unique, because other tests' meters may report too
        // Statistics are refreshed only where a dispatcher runs (CR-03). Its claims fail here, so the messages stay due.
        var store = new InMemoryOutboxStoreWithDestinations { ClaimFailure = _ => new TimeoutException("claims are off in this test") };
        store.Add(destination: marker);
        store.Add(destination: marker);
        store.Add(destination: marker + "-email");

        var due = new ConcurrentDictionary<string, long>(StringComparer.Ordinal);
        var ages = new ConcurrentDictionary<string, double>(StringComparer.Ordinal);
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, l) =>
        {
            if (instrument.Meter.Name == DbRelayDiagnostics.MeterName && instrument.Name.StartsWith("dbrelay.destination.", StringComparison.Ordinal))
            {
                l.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) => Record(due, instrument, value, tags));
        listener.SetMeasurementEventCallback<double>((instrument, value, tags, _) => Record(ages, instrument, value, tags));
        listener.Start();

        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddDbRelay(relay =>
        {
            relay.UseStorage(_ => store);
            relay.UseDeliveryHandler((_, _) => Task.FromResult(DeliveryResult.Delivered()));
            relay.ConfigureMaintenance(m =>
            {
                m.CleanupEnabled = false;
                m.StatisticsInterval = TimeSpan.FromSeconds(1);
                m.DestinationStatisticsEnabled = true;
            });
        });
        using var host = builder.Build();
        await host.StartAsync(Ct);

        var deadline = DateTime.UtcNow.AddSeconds(15);
        while (!(due.TryGetValue(marker, out var count) && count == 2 && due.ContainsKey(marker + "-email")) && DateTime.UtcNow < deadline)
        {
            listener.RecordObservableInstruments();
            await Task.Delay(100, Ct);
        }

        await host.StopAsync(Ct);
        Assert.Equal(2, due[marker]);
        Assert.Equal(1, due[marker + "-email"]);
        Assert.True(ages[marker] >= 0);

        static void Record<T>(ConcurrentDictionary<string, T> target, Instrument instrument, T value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
        {
            foreach (var tag in tags)
            {
                if (tag.Key == "dbrelay.destination" && tag.Value is string destination)
                {
                    target[destination] = value;
                }
            }
        }
    }

    private sealed class MinimalAdmin : IOutboxAdmin
    {
        public Task<OutboxMessageDetails?> GetAsync(Guid messageId, CancellationToken cancellationToken = default) => throw new NotImplementedException();

        public Task<IReadOnlyList<OutboxMessageDetails>> QueryAsync(OutboxQuery query, CancellationToken cancellationToken = default) => throw new NotImplementedException();

        public Task<OutboxStatistics> GetStatisticsAsync(CancellationToken cancellationToken = default) => throw new NotImplementedException();

        public Task<bool> RequeueAsync(Guid messageId, CancellationToken cancellationToken = default) => throw new NotImplementedException();

        public Task<int> RequeueDeadLetteredAsync(string? messageType, int maxCount, CancellationToken cancellationToken = default) => throw new NotImplementedException();

        public Task<int> PurgeDeliveredAsync(TimeSpan olderThan, CancellationToken cancellationToken = default) => throw new NotImplementedException();
    }
}
