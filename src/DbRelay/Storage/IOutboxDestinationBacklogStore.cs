namespace DbRelay.Storage;

/// <summary>
/// Optional storage capability (ADR 0003 pattern, ADR 0008): due messages grouped by destination, for
/// <see cref="IOutboxAdmin.GetDestinationBacklogAsync"/> and the <c>dbrelay.destination.*</c> gauges.
/// </summary>
/// <remarks>
/// "Due" has the meaning of <see cref="OutboxStatistics.OldestDueAge"/>: status Pending or Processing, and
/// <c>available_at</c> at or before the database's current time. Ages are measured with the database clock. All built-in
/// providers implement it.
/// </remarks>
public interface IOutboxDestinationBacklogStore
{
    /// <summary>
    /// Returns up to <paramref name="maxDestinations"/> destinations that have due messages, the one whose oldest due message is
    /// oldest first. Messages without a destination form one entry with a <see langword="null"/> destination.
    /// </summary>
    /// <param name="maxDestinations">The maximum number of entries (1 to 1000).</param>
    /// <param name="cancellationToken">Cancels the query.</param>
    /// <returns>The entries, oldest first.</returns>
    Task<IReadOnlyList<OutboxDestinationBacklog>> GetDestinationBacklogAsync(int maxDestinations, CancellationToken cancellationToken);
}
