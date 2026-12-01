using DbRelay;

namespace IdempotentConsumer.Sample;

/// <summary>The message the sample enqueues.</summary>
[OutboxMessageType("orders.placed")]
internal sealed record OrderPlaced(Guid OrderId, string Customer, decimal Total);
