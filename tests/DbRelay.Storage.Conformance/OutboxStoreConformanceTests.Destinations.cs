using Xunit;

namespace DbRelay.Storage.Conformance;

/// <summary>
/// Per-destination backlog and the destination filter (ADR 0008, issue #9). Every built-in provider implements
/// <see cref="IOutboxDestinationBacklogStore"/>, so every provider's suite runs these.
/// </summary>
public abstract partial class OutboxStoreConformanceTests
{
    private static EnqueueOptions To(string? destination, TimeSpan? delay = null) => new() { Destination = destination, Delay = delay };

    private void RequireDestinationBacklog()
    {
        RequireDatabase();
        Assert.SkipWhen(Store is not IOutboxDestinationBacklogStore, "The store does not implement IOutboxDestinationBacklogStore.");
    }

    [Fact]
    public async Task Query_filters_by_destination()
    {
        RequireDatabase();
        var a1 = await EnqueueStandaloneAsync(new TestMessage("a1"), To("billing"));
        var a2 = await EnqueueStandaloneAsync(new TestMessage("a2"), To("billing"));
        await EnqueueStandaloneAsync(new TestMessage("b"), To("email"));
        await EnqueueStandaloneAsync(new TestMessage("none"));

        var billing = await Admin.QueryAsync(new OutboxQuery { Destination = "billing" }, Ct);
        Assert.Equal(new[] { a1, a2 }.Order(), billing.Select(m => m.Id).Order());
        Assert.All(billing, m => Assert.Equal("billing", m.Destination));

        Assert.Empty(await Admin.QueryAsync(new OutboxQuery { Destination = "unknown" }, Ct));
        Assert.Single(await Admin.QueryAsync(new OutboxQuery { Destination = "email", Status = OutboxMessageStatus.Pending }, Ct));
    }

    [Fact]
    public async Task Destination_backlog_groups_due_messages_by_destination_oldest_first()
    {
        RequireDestinationBacklog();

        // Delivered first, so it is no longer due. The claim takes the oldest due message, which is this one.
        var delivered = await EnqueueStandaloneAsync(new TestMessage("done"), To("done"));
        var token = Guid.NewGuid();
        Assert.Equal(delivered, Assert.Single(await ClaimAsync(batchSize: 1, token: token)).Id);
        Assert.True(await Store.MarkDeliveredAsync(delivered, token, Ct));

        // Then, in this order (spaced out, so the oldest due message of each group is distinct): two for "slow", one for
        // "fast", one without a destination, and one for "later" that is not due for an hour.
        await EnqueueStandaloneAsync(new TestMessage("s1"), To("slow"));
        await EnqueueStandaloneAsync(new TestMessage("s2"), To("slow"));
        await Task.Delay(50, Ct);
        await EnqueueStandaloneAsync(new TestMessage("f1"), To("fast"));
        await Task.Delay(50, Ct);
        await EnqueueStandaloneAsync(new TestMessage("n1"));
        await EnqueueStandaloneAsync(new TestMessage("l1"), To("later", TimeSpan.FromHours(1)));

        var backlog = await Admin.GetDestinationBacklogAsync(10, Ct);
        Assert.Equal(["slow", "fast", null], backlog.Select(b => b.Destination));
        Assert.Equal([2L, 1L, 1L], backlog.Select(b => b.Due));
        Assert.All(backlog, b => Assert.True(b.OldestDueAge >= TimeSpan.Zero && b.OldestDueAge < TimeSpan.FromMinutes(5), $"{b.Destination}: {b.OldestDueAge}"));
        Assert.True(backlog[0].OldestDueAge >= backlog[1].OldestDueAge, $"slow {backlog[0].OldestDueAge} < fast {backlog[1].OldestDueAge}");

        // The cap keeps the destinations whose oldest due message is oldest.
        Assert.Equal(["slow", "fast"], (await Admin.GetDestinationBacklogAsync(2, Ct)).Select(b => b.Destination));
    }

    [Fact]
    public async Task Destination_backlog_is_empty_when_nothing_is_due()
    {
        RequireDestinationBacklog();
        await EnqueueStandaloneAsync(new TestMessage("later"), To("later", TimeSpan.FromHours(1)));
        Assert.Empty(await Admin.GetDestinationBacklogAsync(10, Ct));
    }
}
