using Dapper;
using DbRelay;
using Npgsql;

namespace IdempotentConsumer.Sample;

/// <summary>
/// An idempotent consumer. DbRelay delivers at least once, so a message can arrive again, for example when a worker dies after
/// the effect was committed but before the acknowledgement was written. This handler records the message ID in the same
/// transaction as its effect, so the effect is applied exactly once however often the message arrives.
/// </summary>
internal sealed class InvoiceHandler(
    NpgsqlDataSource receiverDatabase,
    IMessageSerializer serializer,
    LostAcknowledgement lostAcknowledgement,
    ILogger<InvoiceHandler> logger) : IMessageDeliveryHandler
{
    public async Task<DeliveryResult> DeliverAsync(OutboxMessage message, CancellationToken cancellationToken)
    {
        var order = serializer.Deserialize<OrderPlaced>(message.Payload.Span);

        // snippet: idempotent-consumer
        await using var connection = await receiverDatabase.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        // The primary key on message_id decides: a second delivery of the same message inserts nothing.
        var firstDelivery = await connection.ExecuteAsync(
            "INSERT INTO receiver.processed_messages (message_id) VALUES (@Id) ON CONFLICT DO NOTHING",
            new { message.Id },
            transaction) == 1;

        if (firstDelivery)
        {
            await connection.ExecuteAsync(
                "INSERT INTO receiver.invoices (order_id, customer, total) VALUES (@OrderId, @Customer, @Total)",
                order,
                transaction);
        }

        await transaction.CommitAsync(cancellationToken); // the ID and the effect commit together, or neither does
        // end-snippet

        logger.LogInformation(
            "Message {MessageId}, attempt {Attempt}: {Outcome}",
            message.Id,
            message.Attempt,
            firstDelivery ? "invoice created" : "duplicate delivery, nothing to do");

        // Simulates a lost acknowledgement once: the effect is committed, but DbRelay is told to try again, so the message
        // arrives a second time. In production this happens when a worker crashes between its commit and the acknowledgement.
        return lostAcknowledgement.ShouldSimulate()
            ? DeliveryResult.Retry("simulated lost acknowledgement", TimeSpan.FromSeconds(1))
            : DeliveryResult.Delivered();
    }
}

/// <summary>Makes the very first acknowledgement "go missing", once.</summary>
internal sealed class LostAcknowledgement
{
    private int _used;

    public bool ShouldSimulate() => Interlocked.Exchange(ref _used, 1) == 0;
}
