using DbRelay;

namespace EfCore.Sample;

/// <summary>The request body of <c>POST /orders</c>.</summary>
public sealed record PlaceOrderRequest(string Customer, decimal Total);

/// <summary>
/// The event written to the outbox when an order is placed. The explicit name is stored with the message and stays stable
/// if the class is renamed or moved.
/// </summary>
[OutboxMessageType("orders.placed")]
public sealed record OrderPlaced(Guid OrderId, string Customer, decimal Total);
