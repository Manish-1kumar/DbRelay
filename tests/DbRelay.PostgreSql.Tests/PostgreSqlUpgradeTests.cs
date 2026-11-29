using Dapper;
using DbRelay.Storage;
using DbRelay.Storage.Conformance;
using Microsoft.Extensions.DependencyInjection;

namespace DbRelay.PostgreSql.Tests;

/// <summary>
/// Schema version 1 (DbRelay 0.1 to 0.3) to version 2 (ADR 0007): <c>EnsureCreatedAsync</c> only adds objects and keeps every
/// existing row and its state.
/// </summary>
public sealed class PostgreSqlUpgradeTests(PostgreSqlFixture fixture)
{
    /// <summary>The version 1 create script exactly as DbRelay 0.3.0 shipped it (comments removed).</summary>
    private const string Version1Script =
        """
        CREATE SCHEMA IF NOT EXISTS "{{schema}}";
        CREATE TABLE IF NOT EXISTS "{{schema}}"."outbox_messages" (
            id               uuid         PRIMARY KEY,
            message_type     text         NOT NULL,
            destination      text         NULL,
            payload          bytea        NOT NULL,
            content_type     text         NOT NULL,
            headers          jsonb        NULL,
            correlation_id   text         NULL,
            causation_id     text         NULL,
            status           smallint     NOT NULL DEFAULT 0,
            attempt_count    integer      NOT NULL DEFAULT 0,
            created_at       timestamptz  NOT NULL DEFAULT now(),
            scheduled_at     timestamptz  NOT NULL,
            available_at     timestamptz  NOT NULL,
            lock_token       uuid         NULL,
            locked_by        text         NULL,
            last_attempt_at  timestamptz  NULL,
            delivered_at     timestamptz  NULL,
            dead_lettered_at timestamptz  NULL,
            last_error       text         NULL,
            CONSTRAINT "ck_outbox_messages_status" CHECK (status BETWEEN 0 AND 3)
        );
        CREATE INDEX IF NOT EXISTS "ix_outbox_messages_claim" ON "{{schema}}"."outbox_messages" (available_at) WHERE status IN (0, 1);
        CREATE INDEX IF NOT EXISTS "ix_outbox_messages_cleanup" ON "{{schema}}"."outbox_messages" (delivered_at) WHERE status = 2;
        CREATE INDEX IF NOT EXISTS "ix_outbox_messages_dead" ON "{{schema}}"."outbox_messages" (dead_lettered_at) WHERE status = 3;
        CREATE TABLE IF NOT EXISTS "{{schema}}".schema_version (
            component  text         PRIMARY KEY,
            version    integer      NOT NULL,
            applied_at timestamptz  NOT NULL DEFAULT now()
        );
        INSERT INTO "{{schema}}".schema_version (component, version) VALUES ('outbox:outbox_messages', 1) ON CONFLICT (component) DO NOTHING;
        """;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task EnsureCreated_upgrades_a_version_1_schema_and_keeps_its_rows()
    {
        Assert.SkipWhen(fixture.SkipReason is not null, fixture.SkipReason ?? string.Empty);
        var schema = PostgreSqlTestHelpers.NewSchemaName();
        await using (var connection = await fixture.DataSource.OpenConnectionAsync(Ct))
        {
            await connection.ExecuteAsync(Version1Script.Replace("{{schema}}", schema, StringComparison.Ordinal));

            // Rows written by 0.3.0: one pending, one leased, one delivered, one dead-lettered.
            await connection.ExecuteAsync(
                $"""
                INSERT INTO "{schema}".outbox_messages (id, message_type, payload, content_type, status, attempt_count, scheduled_at, available_at, delivered_at, dead_lettered_at)
                VALUES
                    ('00000000-0000-0000-0000-000000000001', 'conformance.test', '\x7b7d', 'application/json', 0, 0, now() - interval '1 minute', now() - interval '1 minute', NULL, NULL),
                    ('00000000-0000-0000-0000-000000000002', 'conformance.test', '\x7b7d', 'application/json', 1, 1, now(), now() + interval '1 hour', NULL, NULL),
                    ('00000000-0000-0000-0000-000000000003', 'conformance.test', '\x7b7d', 'application/json', 2, 1, now(), now(), now(), NULL),
                    ('00000000-0000-0000-0000-000000000004', 'conformance.test', '\x7b7d', 'application/json', 3, 5, now(), now(), NULL, now())
                """);
        }

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbRelay(relay =>
        {
            relay.UsePostgreSql(fixture.DataSource, pg => pg.Schema = schema);
            relay.DisableDispatcher();
        });
        await using var provider = services.BuildServiceProvider();
        try
        {
            await provider.GetRequiredService<IOutboxSchemaManager>().EnsureCreatedAsync(Ct);
            await provider.GetRequiredService<IOutboxSchemaManager>().EnsureCreatedAsync(Ct); // idempotent on version 2

            await using var connection = await fixture.DataSource.OpenConnectionAsync(Ct);
            Assert.Equal(2, await connection.ExecuteScalarAsync<int>($"SELECT version FROM \"{schema}\".schema_version WHERE component = 'outbox:outbox_messages'"));
            var statuses = (await connection.QueryAsync<short>($"SELECT status FROM \"{schema}\".outbox_messages ORDER BY id")).ToArray();
            Assert.Equal([0, 1, 2, 3], statuses);
            Assert.Equal(0, await connection.ExecuteScalarAsync<int>($"SELECT count(*) FROM \"{schema}\".outbox_messages WHERE ordering_key IS NOT NULL OR ordering_seq IS NOT NULL"));

            // The old pending row is claimable, the old leased row is still leased, and keys work on the upgraded table.
            var store = provider.GetRequiredService<IOutboxStore>();
            var outbox = provider.GetRequiredService<IOutbox>();
            var keyed = await outbox.EnqueueStandaloneAsync(new TestMessage("new"), new EnqueueOptions { OrderingKey = "order-1" }, Ct);
            var claimed = await store.ClaimAsync(new ClaimRequest(10, TimeSpan.FromMinutes(1), Guid.NewGuid(), "upgrade-test"), Ct);
            Assert.Equal(
                new[] { Guid.Parse("00000000-0000-0000-0000-000000000001"), keyed }.Order(),
                claimed.Select(m => m.Id).Order());
            Assert.Equal(1L, claimed.Single(m => m.Id == keyed).OrderingSequence);
        }
        finally
        {
            await PostgreSqlTestHelpers.DropSchemaAsync(fixture.DataSource, schema);
        }
    }
}
