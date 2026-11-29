using Dapper;
using DbRelay.Storage;
using DbRelay.Storage.Conformance;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;

namespace DbRelay.SqlServer.Tests;

/// <summary>
/// Schema version 1 (DbRelay 0.2 and 0.3) to version 2 (ADR 0007): the create script only adds objects and keeps every existing
/// row and its state, whether it runs through <c>EnsureCreatedAsync</c> or is applied by hand from <c>GetCreateScript()</c>.
/// </summary>
public sealed class SqlServerUpgradeTests(SqlServerFixture fixture)
{
    /// <summary>The version 1 create script exactly as DbRelay 0.3.0 shipped it (comments removed).</summary>
    private const string Version1Script =
        """
        SET ANSI_NULLS ON;
        SET QUOTED_IDENTIFIER ON;
        GO
        IF SCHEMA_ID(N'{{schema}}') IS NULL
            EXEC(N'CREATE SCHEMA [{{schema}}]');
        GO
        IF OBJECT_ID(N'[{{schema}}].[{{table}}]', N'U') IS NULL
            CREATE TABLE [{{schema}}].[{{table}}] (
                [sequence]         bigint           IDENTITY(1, 1) NOT NULL,
                [id]               uniqueidentifier NOT NULL,
                [message_type]     nvarchar(256)    NOT NULL,
                [destination]      nvarchar(512)    NULL,
                [payload]          varbinary(max)   NOT NULL,
                [content_type]     nvarchar(128)    NOT NULL,
                [headers]          nvarchar(max)    NULL,
                [correlation_id]   nvarchar(128)    NULL,
                [causation_id]     nvarchar(128)    NULL,
                [status]           tinyint          NOT NULL CONSTRAINT [df_{{table}}_status] DEFAULT (0),
                [attempt_count]    int              NOT NULL CONSTRAINT [df_{{table}}_attempt_count] DEFAULT (0),
                [created_at]       datetime2(3)     NOT NULL,
                [scheduled_at]     datetime2(3)     NOT NULL,
                [available_at]     datetime2(3)     NOT NULL,
                [lock_token]       uniqueidentifier NULL,
                [locked_by]        nvarchar(256)    NULL,
                [last_attempt_at]  datetime2(3)     NULL,
                [delivered_at]     datetime2(3)     NULL,
                [dead_lettered_at] datetime2(3)     NULL,
                [last_error]       nvarchar(2000)   NULL,
                CONSTRAINT [pk_{{table}}] PRIMARY KEY CLUSTERED ([sequence]),
                CONSTRAINT [ck_{{table}}_status] CHECK ([status] BETWEEN 0 AND 3)
            );
        GO
        IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE [object_id] = OBJECT_ID(N'[{{schema}}].[{{table}}]') AND [name] = N'ux_{{table}}_id')
            CREATE UNIQUE NONCLUSTERED INDEX [ux_{{table}}_id] ON [{{schema}}].[{{table}}] ([id]);
        GO
        IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE [object_id] = OBJECT_ID(N'[{{schema}}].[{{table}}]') AND [name] = N'ix_{{table}}_claim')
            CREATE NONCLUSTERED INDEX [ix_{{table}}_claim] ON [{{schema}}].[{{table}}] ([available_at]) INCLUDE ([status])
                WHERE [status] IN (0, 1);
        GO
        IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE [object_id] = OBJECT_ID(N'[{{schema}}].[{{table}}]') AND [name] = N'ix_{{table}}_delivered')
            CREATE NONCLUSTERED INDEX [ix_{{table}}_delivered] ON [{{schema}}].[{{table}}] ([delivered_at])
                WHERE [status] = 2;
        GO
        IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE [object_id] = OBJECT_ID(N'[{{schema}}].[{{table}}]') AND [name] = N'ix_{{table}}_dead_lettered')
            CREATE NONCLUSTERED INDEX [ix_{{table}}_dead_lettered] ON [{{schema}}].[{{table}}] ([dead_lettered_at]) INCLUDE ([message_type])
                WHERE [status] = 3;
        GO
        IF OBJECT_ID(N'[{{schema}}].[schema_version]', N'U') IS NULL
            CREATE TABLE [{{schema}}].[schema_version] (
                [component]  nvarchar(128) NOT NULL,
                [version]    int           NOT NULL,
                [applied_at] datetime2(3)  NOT NULL CONSTRAINT [df_{{schema}}_schema_version_applied_at] DEFAULT (SYSUTCDATETIME()),
                CONSTRAINT [pk_{{schema}}_schema_version] PRIMARY KEY CLUSTERED ([component])
            );
        GO
        IF NOT EXISTS (SELECT 1 FROM [{{schema}}].[schema_version] WHERE [component] = N'outbox:{{table}}')
            INSERT INTO [{{schema}}].[schema_version] ([component], [version]) VALUES (N'outbox:{{table}}', 1);
        GO
        """;

    private static readonly Guid Pending = Guid.Parse("00000000-0000-0000-0000-000000000001");
    private static readonly Guid Leased = Guid.Parse("00000000-0000-0000-0000-000000000002");
    private static readonly Guid Delivered = Guid.Parse("00000000-0000-0000-0000-000000000003");
    private static readonly Guid DeadLettered = Guid.Parse("00000000-0000-0000-0000-000000000004");
    private static readonly Guid LeaseToken = Guid.Parse("10000000-0000-0000-0000-000000000002");

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task Version_1_schema_is_upgraded_in_place_and_keeps_its_rows(bool rcsi, bool applyScriptByHand)
    {
        Assert.SkipWhen(fixture.GetSkipReason(rcsi) is not null, fixture.GetSkipReason(rcsi) ?? string.Empty);
        var connectionString = fixture.GetConnectionString(rcsi)!;
        var schema = DbRelay.Testing.TestSchemaNames.New("p");
        var table = $"[{schema}].[outbox_messages]";

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbRelay(relay =>
        {
            relay.UseSqlServer(connectionString, o => o.Schema = schema);
            relay.DisableDispatcher();
        });
        await using var provider = services.BuildServiceProvider();
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(Ct);
        try
        {
            foreach (var batch in Batches(Version1Script.Replace("{{schema}}", schema, StringComparison.Ordinal).Replace("{{table}}", "outbox_messages", StringComparison.Ordinal)))
            {
                await connection.ExecuteAsync(batch);
            }

            // Rows written by 0.3.0: one pending, one leased, one delivered, one dead-lettered.
            await connection.ExecuteAsync(
                $"""
                DECLARE @now datetime2(3) = SYSUTCDATETIME();
                INSERT INTO {table} ([id], [message_type], [payload], [content_type], [status], [attempt_count], [created_at], [scheduled_at], [available_at], [lock_token], [locked_by], [last_attempt_at], [delivered_at], [dead_lettered_at], [last_error])
                VALUES
                    (@pending, N'conformance.test', 0x7B7D, N'application/json', 0, 0, DATEADD(minute, -1, @now), DATEADD(minute, -1, @now), DATEADD(minute, -1, @now), NULL, NULL, NULL, NULL, NULL, NULL),
                    (@leased, N'conformance.test', 0x7B7D, N'application/json', 1, 1, @now, @now, DATEADD(hour, 1, @now), @token, N'old-worker', @now, NULL, NULL, NULL),
                    (@delivered, N'conformance.test', 0x7B7D, N'application/json', 2, 1, @now, @now, @now, NULL, N'old-worker', @now, @now, NULL, NULL),
                    (@dead, N'conformance.test', 0x7B7D, N'application/json', 3, 5, @now, @now, @now, NULL, N'old-worker', @now, NULL, @now, N'poison');
                """,
                new { pending = Pending, leased = Leased, delivered = Delivered, dead = DeadLettered, token = LeaseToken });

            var manager = provider.GetRequiredService<IOutboxSchemaManager>();
            if (applyScriptByHand)
            {
                // A migration tool applying GetCreateScript() batch by batch, outside any transaction, twice.
                for (var run = 0; run < 2; run++)
                {
                    foreach (var batch in Batches(manager.GetCreateScript()))
                    {
                        await connection.ExecuteAsync(batch);
                    }
                }
            }
            else
            {
                await manager.EnsureCreatedAsync(Ct);
                await manager.EnsureCreatedAsync(Ct); // idempotent on version 2
            }

            Assert.Equal(2, await connection.ExecuteScalarAsync<int>($"SELECT [version] FROM [{schema}].[schema_version] WHERE [component] = N'outbox:outbox_messages';"));
            var rows = (await connection.QueryAsync<(Guid Id, byte Status, int Attempts, Guid? Token)>(
                $"SELECT [id], [status], [attempt_count], [lock_token] FROM {table} ORDER BY [sequence];")).ToList();
            Assert.Equal([(Pending, (byte)0, 0, (Guid?)null), (Leased, (byte)1, 1, LeaseToken), (Delivered, (byte)2, 1, null), (DeadLettered, (byte)3, 5, null)], rows);
            Assert.Equal(0, await connection.ExecuteScalarAsync<int>($"SELECT COUNT(*) FROM {table} WHERE [ordering_key] IS NOT NULL OR [ordering_seq] IS NOT NULL;"));
            Assert.Equal(1, await connection.ExecuteScalarAsync<int>(
                "SELECT COUNT(*) FROM sys.indexes WHERE [object_id] = OBJECT_ID(@t) AND [name] = N'ix_outbox_messages_ordering';", new { t = table }));
            Assert.NotNull(await connection.ExecuteScalarAsync<int?>("SELECT OBJECT_ID(@t, N'U');", new { t = $"[{schema}].[outbox_messages_keys]" }));

            // The old pending row is claimable, the old leased row is still leased (and its token still guards it), and keys work on
            // the upgraded table.
            var store = provider.GetRequiredService<IOutboxStore>();
            var outbox = provider.GetRequiredService<IOutbox>();
            var admin = provider.GetRequiredService<IOutboxAdmin>();
            var keyed = await outbox.EnqueueStandaloneAsync(new TestMessage("new"), new EnqueueOptions { OrderingKey = "order-1" }, Ct);
            var claimed = await store.ClaimAsync(new ClaimRequest(10, TimeSpan.FromMinutes(1), Guid.NewGuid(), "upgrade-test"), Ct);
            Assert.Equal(new[] { Pending, keyed }.Order(), claimed.Select(m => m.Id).Order());
            Assert.Equal(1L, claimed.Single(m => m.Id == keyed).OrderingSequence);
            Assert.Null(claimed.Single(m => m.Id == Pending).OrderingKey);
            Assert.True(await store.MarkDeliveredAsync(Leased, LeaseToken, Ct));
            Assert.Equal(OutboxMessageStatus.DeadLettered, (await admin.GetAsync(DeadLettered, Ct))!.Status);
            Assert.True(await admin.RequeueAsync(DeadLettered, Ct)); // an old dead letter (no key) is still requeueable
        }
        finally
        {
            await TestDatabase.DropSchemaAsync(connection, schema);
        }
    }

    private static IEnumerable<string> Batches(string script) =>
        System.Text.RegularExpressions.Regex.Split(script.Replace("\r\n", "\n", StringComparison.Ordinal), @"^\s*GO\s*$", System.Text.RegularExpressions.RegexOptions.Multiline | System.Text.RegularExpressions.RegexOptions.IgnoreCase)
            .Where(b => b.Split('\n').Any(l => l.Trim().Length > 0 && !l.TrimStart().StartsWith("--", StringComparison.Ordinal)));
}
