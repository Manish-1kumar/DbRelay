using DbRelay.Storage;

namespace DbRelay.Tests.Fakes;

/// <summary>The in-memory store plus the ADR 0008 capability, for tests of the destination backlog and gauges.</summary>
public sealed class InMemoryOutboxStoreWithDestinations(TimeProvider? time = null) : InMemoryOutboxStore(time), IOutboxDestinationBacklogStore
{
    public Task<IReadOnlyList<OutboxDestinationBacklog>> GetDestinationBacklogAsync(int maxDestinations, CancellationToken cancellationToken) =>
        Task.FromResult(ComputeDestinationBacklog(maxDestinations));
}
