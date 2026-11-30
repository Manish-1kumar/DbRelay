namespace DbRelay.Storage;

/// <summary>
/// An optional storage capability (ADR 0003 pattern): the store supports per-key ordering (ADR 0007). DbRelay accepts
/// <see cref="EnqueueOptions.OrderingKey"/> only when the configured store implements this interface.
/// </summary>
/// <remarks>
/// <para>By implementing it, a store promises the following, verified by the storage conformance test suite.</para>
/// <list type="bullet">
/// <item><description>
/// <b>Insert.</b> For records with an <see cref="OutboxRecord.OrderingKey"/>, <see cref="IOutboxStore.InsertAsync"/> and
/// <see cref="IOutboxStore.InsertStandaloneAsync"/> lock the key in the insert's transaction (held until that transaction ends)
/// and give the records the key's next sequence numbers, in list order. Concurrent transactions for the same key therefore
/// receive sequence numbers in commit order. Records without a key are inserted exactly as before.
/// </description></item>
/// <item><description>
/// <b>Claim.</b> <see cref="IOutboxStore.ClaimAsync"/> claims a keyed message only if no message with the same key and a lower
/// sequence number is Pending or Processing. A batch never holds two messages of one key. Delivered and dead-lettered
/// messages do not hold back their key. (One exception: a dead letter requeued after its key was deleted can share a
/// sequence number with a newer message of the key, and the two are then not ordered relative to each other.)
/// </description></item>
/// <item><description>
/// <b>Cleanup.</b> <see cref="DeleteIdleOrderingKeysAsync"/> never deletes a key while it has a Pending or Processing
/// message, including one committed while the cleanup runs, and never blocks on a key that an enqueuing transaction holds.
/// </description></item>
/// <item><description>
/// <b>Read.</b> <see cref="OutboxMessageDetails.OrderingKey"/> and <see cref="OutboxMessageDetails.OrderingSequence"/> are
/// returned by claims, <see cref="IOutboxStore.GetAsync"/> and <see cref="IOutboxStore.QueryAsync"/>.
/// </description></item>
/// </list>
/// </remarks>
public interface IOrderedOutboxStore
{
    /// <summary>
    /// Deletes up to <paramref name="maxCount"/> key rows that have no Pending or Processing message and have not been used
    /// for longer than <paramref name="olderThan"/>. Safe to run concurrently from several instances. A deleted key
    /// starts again at sequence 1 when it is next used, which is safe because only Pending and Processing messages are compared.
    /// </summary>
    /// <param name="olderThan">How long a key must have been idle.</param>
    /// <param name="maxCount">The maximum number of key rows to delete in this call.</param>
    /// <param name="cancellationToken">Cancels the delete.</param>
    /// <returns>The number of key rows deleted.</returns>
    Task<int> DeleteIdleOrderingKeysAsync(TimeSpan olderThan, int maxCount, CancellationToken cancellationToken);
}
