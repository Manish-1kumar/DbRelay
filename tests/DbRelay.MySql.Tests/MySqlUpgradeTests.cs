using Dapper;
using DbRelay.Storage;
using DbRelay.Storage.Conformance;
using Microsoft.Extensions.DependencyInjection;
using MySqlConnector;
using static DbRelay.MySql.Tests.MySqlTestHelpers;

namespace DbRelay.MySql.Tests;

/// <summary>
/// Schema version 1 (DbRelay 0.3) to version 2 (ADR 0007): <c>EnsureCreatedAsync</c> and the create script only add objects and keep
/// every existing row and its state, on MySQL and MariaDB, which has <c>ADD COLUMN IF NOT EXISTS</c> while MySQL does not.
/// </summary>
public sealed class MySqlUpgradeTests(MySqlFixture fixture)
{
    /// <summary>The version 1 create script exactly as DbRelay 0.3.0 shipped it (comments removed, default index names).</summary>
    private const string Version1Script =
        """
        CREATE TABLE IF NOT EXISTS {{table}} (
            id               BINARY(16)   NOT NULL,
            message_type     VARCHAR(256) NOT NULL,
            destination      VARCHAR(512) NULL,
            payload          LONGBLOB     NOT NULL,
            payload_size     BIGINT       AS (OCTET_LENGTH(payload)) STORED,
            content_type     VARCHAR(128) NOT NULL,
            headers          MEDIUMTEXT   NULL,
            correlation_id   VARCHAR(128) NULL,
            causation_id     VARCHAR(128) NULL,
            status           TINYINT      NOT NULL DEFAULT 0,
            attempt_count    INT          NOT NULL DEFAULT 0,
            created_at       DATETIME(6)  NOT NULL,
            scheduled_at     DATETIME(6)  NOT NULL,
            available_at     DATETIME(6)  NOT NULL,
            lock_token       BINARY(16)   NULL,
            locked_by        VARCHAR(256) NULL,
            last_attempt_at  DATETIME(6)  NULL,
            delivered_at     DATETIME(6)  NULL,
            dead_lettered_at DATETIME(6)  NULL,
            last_error       MEDIUMTEXT   NULL,
            claim_at         DATETIME(6)  AS (CASE WHEN status IN (0, 1) THEN available_at END) VIRTUAL,
            cleanup_at       DATETIME(6)  AS (CASE WHEN status = 2 THEN delivered_at END) VIRTUAL,
            dead_at          DATETIME(6)  AS (CASE WHEN status = 3 THEN dead_lettered_at END) VIRTUAL,
            PRIMARY KEY (id),
            KEY `ix_outbox_messages_claim` (claim_at, status),
            KEY `ix_outbox_messages_cleanup` (cleanup_at),
            KEY `ix_outbox_messages_dead` (dead_at),
            CHECK (status BETWEEN 0 AND 3)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_bin;

        CREATE TABLE IF NOT EXISTS {{version_table}} (
            component  VARCHAR(128) NOT NULL,
            version    INT          NOT NULL,
            applied_at DATETIME(6)  NOT NULL,
            PRIMARY KEY (component)
        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_bin;

        INSERT IGNORE INTO {{version_table}} (component, version, applied_at) VALUES ('outbox:outbox_messages', 1, UTC_TIMESTAMP(6));
        """;

    private static readonly Guid PendingId = Guid.Parse("00000000-0000-0000-0000-000000000001");
    private static readonly Guid LeasedId = Guid.Parse("00000000-0000-0000-0000-000000000002");
    private static readonly Guid DeliveredId = Guid.Parse("00000000-0000-0000-0000-000000000003");
    private static readonly Guid DeadId = Guid.Parse("00000000-0000-0000-0000-000000000004");
    private static readonly Guid LeaseToken = Guid.Parse("00000000-0000-0000-0000-0000000000aa");

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private void RequireDatabase() => Assert.SkipWhen(fixture.SkipReason is not null, fixture.SkipReason ?? string.Empty);

    private ServiceProvider Build(string schema)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbRelay(relay =>
        {
            relay.UseMySql(fixture.ConnectionString, mysql => mysql.Schema = schema);
            relay.DisableDispatcher();
        });
        return services.BuildServiceProvider(new ServiceProviderOptions { ValidateOnBuild = true, ValidateScopes = true });
    }

    /// <summary>A new database with the 0.3.0 schema and one row in each status, as 0.3.0 wrote them.</summary>
    private async Task<string> CreateVersion1Async()
    {
        var schema = NewSchemaName();
        await CreateSchemaAsync(fixture, schema);
        await using var connection = await fixture.OpenAsync();
        await connection.ExecuteAsync(Version1Script
            .Replace("{{table}}", $"{Quote(schema)}.`outbox_messages`", StringComparison.Ordinal)
            .Replace("{{version_table}}", $"{Quote(schema)}.`dbrelay_schema_version`", StringComparison.Ordinal));
        await connection.ExecuteAsync(
            $"""
            INSERT INTO {Quote(schema)}.outbox_messages
                (id, message_type, payload, content_type, status, attempt_count, created_at, scheduled_at, available_at, lock_token, locked_by, last_attempt_at, delivered_at, dead_lettered_at, last_error)
            VALUES
                (UNHEX(@Pending), 'conformance.test', 0x7B7D, 'application/json', 0, 0, UTC_TIMESTAMP(6) - INTERVAL 1 MINUTE, UTC_TIMESTAMP(6) - INTERVAL 1 MINUTE, UTC_TIMESTAMP(6) - INTERVAL 1 MINUTE, NULL, NULL, NULL, NULL, NULL, NULL),
                (UNHEX(@Leased), 'conformance.test', 0x7B7D, 'application/json', 1, 1, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6), UTC_TIMESTAMP(6) + INTERVAL 1 HOUR, UNHEX(@Token), 'worker-0.3', UTC_TIMESTAMP(6), NULL, NULL, NULL),
                (UNHEX(@Delivered), 'conformance.test', 0x7B7D, 'application/json', 2, 1, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6), UTC_TIMESTAMP(6), NULL, 'worker-0.3', UTC_TIMESTAMP(6), UTC_TIMESTAMP(6), NULL, NULL),
                (UNHEX(@Dead), 'conformance.test', 0x7B7D, 'application/json', 3, 5, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6), UTC_TIMESTAMP(6), NULL, 'worker-0.3', UTC_TIMESTAMP(6), NULL, UTC_TIMESTAMP(6), 'poison')
            """,
            new { Pending = Hex(PendingId), Leased = Hex(LeasedId), Delivered = Hex(DeliveredId), Dead = Hex(DeadId), Token = Hex(LeaseToken) });
        return schema;
    }

    private async Task AssertVersion2WithRowsKeptAsync(string schema)
    {
        await using var connection = await fixture.OpenAsync();
        Assert.Equal(2, await connection.ExecuteScalarAsync<int>(
            $"SELECT version FROM {Quote(schema)}.dbrelay_schema_version WHERE component = 'outbox:outbox_messages'"));

        var table = $"{Quote(schema)}.outbox_messages";
        Assert.Equal([0, 1, 2, 3], await connection.QueryAsync<int>($"SELECT status FROM {table} ORDER BY id"));
        Assert.Equal([0, 1, 1, 5], await connection.QueryAsync<int>($"SELECT attempt_count FROM {table} ORDER BY id"));
        Assert.Equal(["7B7D", "7B7D", "7B7D", "7B7D"], await connection.QueryAsync<string>($"SELECT HEX(payload) FROM {table} ORDER BY id"));
        Assert.Equal(Hex(LeaseToken).ToUpperInvariant(), await connection.ExecuteScalarAsync<string>(
            $"SELECT HEX(lock_token) FROM {table} WHERE id = UNHEX(@Id)", new { Id = Hex(LeasedId) }));
        Assert.Equal("poison", await connection.ExecuteScalarAsync<string>(
            $"SELECT last_error FROM {table} WHERE id = UNHEX(@Id)", new { Id = Hex(DeadId) }));

        // Not backfilled: old rows have no key, so they are unordered and never block a key.
        Assert.Equal(0, await connection.ExecuteScalarAsync<int>(
            $"SELECT COUNT(*) FROM {Quote(schema)}.outbox_messages WHERE ordering_key IS NOT NULL OR ordering_seq IS NOT NULL OR head_key IS NOT NULL"));
    }

    [Fact]
    public async Task EnsureCreated_upgrades_a_version_1_schema_and_keeps_its_rows()
    {
        RequireDatabase();
        var schema = await CreateVersion1Async();
        await using var provider = Build(schema);
        try
        {
            var schemaManager = provider.GetRequiredService<IOutboxSchemaManager>();
            await schemaManager.EnsureCreatedAsync(Ct);
            await schemaManager.EnsureCreatedAsync(Ct); // idempotent on version 2
            await AssertVersion2WithRowsKeptAsync(schema);

            var store = provider.GetRequiredService<IOutboxStore>();
            await store.CheckHealthAsync(Ct);

            // The old pending row is claimable, the old leased row is still leased, and keys work on the upgraded table.
            var outbox = provider.GetRequiredService<IOutbox>();
            var keyed = await outbox.EnqueueStandaloneAsync(new TestMessage("new"), new EnqueueOptions { OrderingKey = "order-1" }, Ct);
            var claimed = await store.ClaimAsync(new ClaimRequest(10, TimeSpan.FromMinutes(1), Guid.NewGuid(), "upgrade-test"), Ct);
            Assert.Equal(new[] { PendingId, keyed }.Order(), claimed.Select(m => m.Id).Order());
            Assert.Equal(1L, claimed.Single(m => m.Id == keyed).OrderingSequence);
            Assert.Null(claimed.Single(m => m.Id == PendingId).OrderingKey);

            // A message that a 0.3 worker leased before the upgrade can still be acknowledged with its token.
            Assert.True(await store.MarkDeliveredAsync(LeasedId, LeaseToken, Ct));
        }
        finally
        {
            await DropSchemaAsync(fixture, schema);
        }
    }

    [Fact]
    public async Task Instances_that_start_together_upgrade_a_version_1_schema_once()
    {
        RequireDatabase();
        var schema = await CreateVersion1Async();
        var providers = Enumerable.Range(0, 4).Select(_ => Build(schema)).ToArray();
        try
        {
            using var start = new ManualResetEventSlim();
            var tasks = providers
                .Select(sp => Task.Run(async () =>
                {
                    start.Wait(Ct);
                    await sp.GetRequiredService<IOutboxSchemaManager>().EnsureCreatedAsync(Ct);
                }))
                .ToArray();
            start.Set();
            await Task.WhenAll(tasks); // an instance that loses a race for a step skips it (errors 1060 and 1061)

            await AssertVersion2WithRowsKeptAsync(schema);
            await providers[0].GetRequiredService<IOutboxStore>().CheckHealthAsync(Ct);
            await using var connection = await fixture.OpenAsync();
            Assert.Equal(1, await connection.ExecuteScalarAsync<int>(
                "SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = @schema AND TABLE_NAME = 'outbox_messages' AND INDEX_NAME = 'ix_outbox_messages_ordering' AND SEQ_IN_INDEX = 1",
                new { schema }));
        }
        finally
        {
            foreach (var sp in providers)
            {
                await sp.DisposeAsync();
            }

            await DropSchemaAsync(fixture, schema);
        }
    }

    [Fact]
    public async Task EnsureCreated_completes_an_upgrade_that_stopped_halfway()
    {
        RequireDatabase();
        var schema = await CreateVersion1Async();
        await using var provider = Build(schema);
        try
        {
            // As if an earlier upgrade stopped after its first step.
            await using (var connection = await fixture.OpenAsync())
            {
                await connection.ExecuteAsync($"ALTER TABLE {Quote(schema)}.outbox_messages ADD COLUMN ordering_key VARCHAR(256) NULL");
            }

            await provider.GetRequiredService<IOutboxSchemaManager>().EnsureCreatedAsync(Ct);
            await AssertVersion2WithRowsKeptAsync(schema);
            await provider.GetRequiredService<IOutboxStore>().CheckHealthAsync(Ct);
        }
        finally
        {
            await DropSchemaAsync(fixture, schema);
        }
    }

    [Fact]
    public async Task The_create_script_upgrades_a_version_1_schema_when_a_migration_tool_runs_it()
    {
        RequireDatabase();
        var schema = await CreateVersion1Async();
        await using var provider = Build(schema);
        try
        {
            // A tool running the script through MySqlConnector needs AllowUserVariables for the guarded steps; it runs it twice.
            var script = provider.GetRequiredService<IOutboxSchemaManager>().GetCreateScript();
            var toolConnection = new MySqlConnectionStringBuilder(fixture.ConnectionString) { AllowUserVariables = true }.ConnectionString;
            for (var run = 0; run < 2; run++)
            {
                await using var connection = new MySqlConnection(toolConnection);
                await connection.OpenAsync(Ct);
                await connection.ExecuteAsync(script);
            }

            await AssertVersion2WithRowsKeptAsync(schema);
            await provider.GetRequiredService<IOutboxStore>().CheckHealthAsync(Ct);
            var keyed = await provider.GetRequiredService<IOutbox>().EnqueueStandaloneAsync(new TestMessage("new"), new EnqueueOptions { OrderingKey = "K" }, Ct);
            Assert.Equal(1L, (await provider.GetRequiredService<IOutboxAdmin>().GetAsync(keyed, Ct))!.OrderingSequence);
        }
        finally
        {
            await DropSchemaAsync(fixture, schema);
        }
    }
}
