using DbRelay.Storage;

namespace DbRelay;

/// <summary>Validates operator requests and delegates them to the storage provider.</summary>
internal sealed class OutboxAdmin : IOutboxAdmin
{
    internal const int MaxSkip = 10_000;

    /// <summary>The most destinations one backlog query returns (ADR 0008).</summary>
    internal const int MaxDestinations = 1000;

    private readonly IOutboxStore _store;

    public OutboxAdmin(IOutboxStore store)
    {
        _store = store;
    }

    public Task<OutboxMessageDetails?> GetAsync(Guid messageId, CancellationToken cancellationToken = default) =>
        _store.GetAsync(messageId, cancellationToken);

    public Task<IReadOnlyList<OutboxMessageDetails>> QueryAsync(OutboxQuery query, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        if (query.Skip is < 0 or > MaxSkip)
        {
            // CR-21: paging sorts every matching row's (created_at, id); a bounded offset keeps that sort in memory.
            throw new ArgumentOutOfRangeException(nameof(query), query.Skip, $"OutboxQuery.Skip must be between 0 and {MaxSkip}. Narrow the query with Status, MessageType or a CreatedAfter/CreatedBefore range instead of paging deeper.");
        }

        if (query.Take is < 1 or > 1000)
        {
            throw new ArgumentOutOfRangeException(nameof(query), query.Take, "OutboxQuery.Take must be between 1 and 1000.");
        }

        if (query.Status is { } status && !Enum.IsDefined(status))
        {
            throw new ArgumentOutOfRangeException(nameof(query), status, "OutboxQuery.Status is not a valid status.");
        }

        if (query.Destination is { Length: 0 })
        {
            // Oracle stores an empty string as NULL (K17), so "empty" would match differently by provider (ADR 0008).
            throw new ArgumentException("OutboxQuery.Destination must not be empty. Use null for no filter.", nameof(query));
        }

        if (query.Destination is { Length: > OutboxLimits.MaxDestinationLength })
        {
            return Task.FromResult<IReadOnlyList<OutboxMessageDetails>>([]); // no stored destination can be longer
        }

        return _store.QueryAsync(query, cancellationToken);
    }

    public Task<IReadOnlyList<OutboxDestinationBacklog>> GetDestinationBacklogAsync(int maxDestinations = 50, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxDestinations, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(maxDestinations, MaxDestinations);
        return _store is IOutboxDestinationBacklogStore backlogStore
            ? backlogStore.GetDestinationBacklogAsync(maxDestinations, cancellationToken)
            : throw new NotSupportedException(
                $"The configured storage provider ('{_store.GetType().FullName}') does not implement DbRelay.Storage.IOutboxDestinationBacklogStore.");
    }

    public Task<OutboxStatistics> GetStatisticsAsync(CancellationToken cancellationToken = default) =>
        _store.GetStatisticsAsync(cancellationToken);

    public Task<bool> RequeueAsync(Guid messageId, CancellationToken cancellationToken = default) =>
        _store.RequeueAsync(messageId, cancellationToken);

    public Task<int> RequeueDeadLetteredAsync(string? messageType, int maxCount, CancellationToken cancellationToken = default)
    {
        if (maxCount is < 1 or > 10000)
        {
            throw new ArgumentOutOfRangeException(nameof(maxCount), maxCount, "maxCount must be between 1 and 10000.");
        }

        return _store.RequeueDeadLetteredAsync(messageType, maxCount, cancellationToken);
    }

    public async Task<int> PurgeDeliveredAsync(TimeSpan olderThan, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(olderThan, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(olderThan, TimeSpan.FromDays(3650)); // same bound for every provider (CR-13)
        const int BatchSize = 5000;
        var total = 0;
        int deleted;
        do
        {
            deleted = await _store.DeleteDeliveredAsync(olderThan, BatchSize, cancellationToken).ConfigureAwait(false);
            total += deleted;
        }
        while (deleted == BatchSize);

        return total;
    }
}
