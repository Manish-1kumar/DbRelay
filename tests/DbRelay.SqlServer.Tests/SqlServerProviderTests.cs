using System.Collections.Concurrent;
using System.Data.Common;
using System.Text;
using System.Xml.Linq;
using Dapper;
using DbRelay.SqlServer.Internal;
using DbRelay.Storage;
using DbRelay.Storage.Conformance;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;

namespace DbRelay.SqlServer.Tests;

/// <summary>SQL Server-specific behaviour that the provider-neutral conformance suite does not cover.</summary>
public sealed partial class SqlServerProviderTests(SqlServerFixture fixture) : IAsyncLifetime
{
    private static readonly XNamespace Showplan = "http://schemas.microsoft.com/sqlserver/2004/07/showplan";

    private readonly List<(ServiceProvider Services, string ConnectionString, string Schema)> _created = [];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        foreach (var (services, connectionString, schema) in _created)
        {
            await services.DisposeAsync();
            await using var connection = new SqlConnection(connectionString);
            await connection.OpenAsync();
            await TestDatabase.DropSchemaAsync(connection, schema);
        }
    }

    // ---- Configuration -----------------------------------------------------------------------------------------------

    [Theory]
    [InlineData("dbo]; DROP TABLE x; --")]
    [InlineData("a b")]
    [InlineData("")]
    [InlineData("1abc")]
    [InlineData("x'y")]
    [InlineData("[dbrelay]")]
    [InlineData("dbrelay.outbox")]
    [InlineData("schéma")]
    [InlineData("a234567890123456789012345678901234567890123456789012345678901234")] // 64 characters
    public void Hostile_or_invalid_identifiers_are_rejected_when_registering(string identifier)
    {
        var services = new ServiceCollection();
        Assert.Throws<ArgumentException>(() => services.AddDbRelay(r => r.UseSqlServer("Server=.;Database=x", o => o.Schema = identifier)));

        services = new ServiceCollection();
        Assert.Throws<ArgumentException>(() => services.AddDbRelay(r => r.UseSqlServer("Server=.;Database=x", o => o.TableName = identifier)));

        services = new ServiceCollection();
        Assert.Throws<ArgumentException>(() => services.AddDbRelay(r => r.UseSqlServer(_ => new SqlConnection(), o => o.Schema = identifier)));
    }

    [Fact]
    public void Reserved_table_name_and_invalid_timeouts_are_rejected()
    {
        Assert.Throws<ArgumentException>(() => new ServiceCollection().AddDbRelay(r => r.UseSqlServer("Server=.", o => o.TableName = "Schema_Version")));
        Assert.Throws<ArgumentOutOfRangeException>(() => new ServiceCollection().AddDbRelay(r => r.UseSqlServer("Server=.", o => o.CommandTimeout = TimeSpan.Zero)));
        Assert.Throws<ArgumentOutOfRangeException>(() => new ServiceCollection().AddDbRelay(r => r.UseSqlServer("Server=.", o => o.CommandTimeout = TimeSpan.FromHours(2))));
        Assert.Throws<ArgumentException>(() => new ServiceCollection().AddDbRelay(r => r.UseSqlServer(" ")));
    }

    [Fact]
    public void Create_script_quotes_configured_names_and_is_never_destructive()
    {
        var services = new ServiceCollection();
        services.AddDbRelay(r =>
        {
            r.UseSqlServer("Server=.", o =>
            {
                o.Schema = "Sales_Outbox";
                o.TableName = "Messages_1";
            });
            r.DisableDispatcher();
        });
        using var provider = services.BuildServiceProvider();
        var script = provider.GetRequiredService<IOutboxSchemaManager>().GetCreateScript();

        Assert.Contains("CREATE TABLE [Sales_Outbox].[Messages_1]", script, StringComparison.Ordinal);
        Assert.Contains("[ix_Messages_1_claim]", script, StringComparison.Ordinal);
        Assert.Contains("WHERE [status] IN (0, 1)", script, StringComparison.Ordinal);
        Assert.DoesNotContain("{{", script, StringComparison.Ordinal);
        Assert.DoesNotContain("DROP ", script, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("TRUNCATE ", script, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("DELETE ", script, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("[dbrelay]", script, StringComparison.Ordinal);

        // Version 2 is additive (ADR 0007): the only ALTER statements add the two nullable columns, each guarded so it runs once.
        // Statements are inspected without the comment lines, which explain the design and may name other statements.
        var code = string.Join('\n', script.Split('\n').Where(line => !line.TrimStart().StartsWith("--", StringComparison.Ordinal)));
        var alters = System.Text.RegularExpressions.Regex.Matches(code, @"\bALTER\b[^;]*;", System.Text.RegularExpressions.RegexOptions.IgnoreCase);
        Assert.Equal(2, alters.Count);
        Assert.All(alters, a => Assert.Matches(@"^ALTER TABLE \[Sales_Outbox\]\.\[Messages_1\] ADD \[ordering_(key\] nvarchar\(256\)|seq\] bigint) NULL;$", a.Value));
        Assert.Contains("IF COL_LENGTH(N'[Sales_Outbox].[Messages_1]', N'ordering_key') IS NULL", script, StringComparison.Ordinal);
        Assert.Contains("IF COL_LENGTH(N'[Sales_Outbox].[Messages_1]', N'ordering_seq') IS NULL", script, StringComparison.Ordinal);
        Assert.Contains("WHERE [status] IN (0, 1) AND [ordering_key] IS NOT NULL;", script, StringComparison.Ordinal);
        Assert.Contains("CREATE TABLE [Sales_Outbox].[Messages_1_keys]", script, StringComparison.Ordinal);
        Assert.Contains("PRIMARY KEY CLUSTERED ([ordering_key]) WITH (IGNORE_DUP_KEY = ON)", script, StringComparison.Ordinal);

        // The only data change moves the recorded version forward, never back.
        var updates = System.Text.RegularExpressions.Regex.Matches(code, @"\bUPDATE\b[^;]*;", System.Text.RegularExpressions.RegexOptions.IgnoreCase);
        var update = Assert.Single(updates);
        Assert.Contains("SET [version] = 2", update.Value, StringComparison.Ordinal);
        Assert.EndsWith("AND [version] < 2;", update.Value, StringComparison.Ordinal);
    }

    [Fact]
    public void Derived_identifiers_stay_within_SQL_Server_limits_for_the_longest_names()
    {
        // ADR 0007: {table}_keys and the new index and constraint names derive from a table name of up to 63 characters.
        var longest = new string('t', 63);
        var schema = new string('s', 63);
        var services = new ServiceCollection();
        services.AddDbRelay(r =>
        {
            r.UseSqlServer("Server=.", o =>
            {
                o.Schema = schema;
                o.TableName = longest;
            });
            r.DisableDispatcher();
        });
        using var provider = services.BuildServiceProvider();
        var script = provider.GetRequiredService<IOutboxSchemaManager>().GetCreateScript();

        var bracketed = System.Text.RegularExpressions.Regex.Matches(script, @"\[([A-Za-z0-9_]+)\]").Select(m => m.Groups[1].Value).Distinct().ToList();
        Assert.Contains(longest + "_keys", bracketed);
        Assert.Contains("ix_" + longest + "_ordering", bracketed);
        Assert.Contains("df_" + longest + "_keys_updated_at", bracketed);
        Assert.All(bracketed, name => Assert.True(name.Length <= 128, $"'{name}' is {name.Length} characters; SQL Server allows 128."));

        // N'...' literals name the same objects (OBJECT_ID, sys.indexes lookups) and must also fit sysname.
        var literals = System.Text.RegularExpressions.Regex.Matches(script, @"N'\[?([A-Za-z0-9_]+)\]?'").Select(m => m.Groups[1].Value);
        Assert.All(literals, name => Assert.True(name.Length <= 128, $"'{name}' is {name.Length} characters; SQL Server allows 128."));
    }

    [Fact]
    public async Task Connection_factory_connections_are_opened_by_DbRelay_and_open_ones_are_refused()
    {
        RequireDatabase(rcsi: false);
        var schema = NewSchema();
        var created = 0;
        var services = Build(fixture.ConnectionString!, schema, relay => relay.UseSqlServer(
            _ =>
            {
                Interlocked.Increment(ref created);
                return new SqlConnection(fixture.ConnectionString);
            },
            o => o.Schema = schema));
        await services.GetRequiredService<IOutboxSchemaManager>().EnsureCreatedAsync(Ct);
        await services.GetRequiredService<IOutboxStore>().CheckHealthAsync(Ct);
        Assert.True(created >= 2);

        await using var open = new SqlConnection(fixture.ConnectionString);
        await open.OpenAsync(Ct);
        var badSchema = NewSchema();
        var bad = Build(fixture.ConnectionString!, badSchema, relay => relay.UseSqlServer(_ => open, o => o.Schema = badSchema));
        await Assert.ThrowsAsync<InvalidOperationException>(() => bad.GetRequiredService<IOutboxStore>().CheckHealthAsync(Ct));
        Assert.Equal(System.Data.ConnectionState.Open, open.State); // not disposed by DbRelay
    }

    // ---- Schema ------------------------------------------------------------------------------------------------------

    [Fact]
    public async Task EnsureCreated_is_safe_under_concurrent_execution()
    {
        RequireDatabase(rcsi: false);
        var schema = NewSchema();
        var managers = Enumerable.Range(0, 8)
            .Select(i => Build(fixture.ConnectionString!, schema, relay => relay.UseSqlServer(fixture.ConnectionString!, o =>
            {
                o.Schema = schema;
                o.TableName = i % 2 == 0 ? "outbox_a" : "outbox_b";
            })))
            .Select(sp => sp.GetRequiredService<IOutboxSchemaManager>())
            .ToList();

        for (var round = 0; round < 3; round++)
        {
            await Task.WhenAll(managers.Select(m => Task.Run(() => m.EnsureCreatedAsync(Ct), Ct)));
        }

        await using var connection = new SqlConnection(fixture.ConnectionString);
        await connection.OpenAsync(Ct);
        foreach (var table in new[] { "outbox_a", "outbox_b" })
        {
            var indexes = (await connection.QueryAsync<string>(
                "SELECT name FROM sys.indexes WHERE object_id = OBJECT_ID(QUOTENAME(@schema) + N'.' + QUOTENAME(@table)) AND name IS NOT NULL ORDER BY name;",
                new { schema, table })).ToList();
            Assert.Equal(
                [$"ix_{table}_claim", $"ix_{table}_dead_lettered", $"ix_{table}_delivered", $"ix_{table}_ordering", $"pk_{table}", $"ux_{table}_id"],
                indexes);

            var keyIndexes = (await connection.QueryAsync<(string Name, bool IgnoreDupKey)>(
                "SELECT name, ignore_dup_key FROM sys.indexes WHERE object_id = OBJECT_ID(QUOTENAME(@schema) + N'.' + QUOTENAME(@keys)) AND name IS NOT NULL ORDER BY name;",
                new { schema, keys = table + "_keys" })).ToList();
            Assert.Equal([($"ix_{table}_keys_idle", false), ($"pk_{table}_keys", true)], keyIndexes);

            var columns = (await connection.QueryAsync<(string Name, string Type, short MaxLength, bool Nullable)>(
                """
                SELECT c.name, t.name, c.max_length, c.is_nullable FROM sys.columns AS c JOIN sys.types AS t ON t.user_type_id = c.user_type_id
                WHERE c.object_id = OBJECT_ID(QUOTENAME(@schema) + N'.' + QUOTENAME(@table)) AND c.name LIKE N'ordering[_]%' ORDER BY c.name;
                """,
                new { schema, table })).ToList();
            Assert.Equal([("ordering_key", "nvarchar", (short)512, true), ("ordering_seq", "bigint", (short)8, true)], columns);
        }

        var versions = (await connection.QueryAsync<(string Component, int Version)>(
            $"SELECT [component], [version] FROM [{schema}].[schema_version] ORDER BY [component];")).ToList();
        Assert.Equal([("outbox:outbox_a", 2), ("outbox:outbox_b", 2)], versions);

        var filter = await connection.ExecuteScalarAsync<string>(
            "SELECT filter_definition FROM sys.indexes WHERE object_id = OBJECT_ID(QUOTENAME(@schema) + N'.[outbox_a]') AND name = N'ix_outbox_a_claim';",
            new { schema });
        Assert.Equal("([status] IN ((0), (1)))", filter);

        var orderingFilter = await connection.ExecuteScalarAsync<string>(
            "SELECT filter_definition FROM sys.indexes WHERE object_id = OBJECT_ID(QUOTENAME(@schema) + N'.[outbox_a]') AND name = N'ix_outbox_a_ordering';",
            new { schema });
        Assert.Equal("(([status] IN ((0), (1))) AND [ordering_key] IS NOT NULL)", orderingFilter);
    }

    // ---- Insert ------------------------------------------------------------------------------------------------------

    [Fact]
    public async Task EnqueueMany_with_1000_messages_is_chunked_below_the_2100_parameter_limit()
    {
        RequireDatabase(rcsi: false);
        var (services, _) = await CreateAsync(rcsi: false);
        var outbox = services.GetRequiredService<IOutbox>();
        var admin = services.GetRequiredService<IOutboxAdmin>();

        Assert.True(SqlServerOutboxSql.MaxInsertRowsPerStatement * SqlServerOutboxSql.InsertParametersPerRow <= 2100);

        IReadOnlyList<Guid> ids;
        await using (var connection = new SqlConnection(fixture.ConnectionString))
        {
            await connection.OpenAsync(Ct);
            await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(Ct);
            ids = await outbox.EnqueueManyAsync(transaction, Enumerable.Range(0, 1000).Select(i => new TestMessage($"bulk{i}")), Ct);
            Assert.NotNull(transaction.Connection); // still active: not committed by DbRelay
            await transaction.CommitAsync(Ct);
        }

        Assert.Equal(1000, ids.Distinct().Count());
        var stored = await admin.QueryAsync(new OutboxQuery { Take = 1000 }, Ct);
        // Chunks run in order, so each 200-row chunk is created before the next; order within one statement is not guaranteed.
        Assert.Equal(ids.Order(), stored.Select(m => m.Id).Order());
        Assert.Equal(1000, stored.Select(m => m.Id).Distinct().Count());
        Assert.Equal("{\"text\":\"bulk999\"}", Encoding.UTF8.GetString(stored[^1].Payload.Span));

        // Without a caller transaction the 1000 rows are still inserted (in DbRelay's own transaction).
        await using (var connection = new SqlConnection(fixture.ConnectionString))
        {
            await connection.OpenAsync(Ct);
            var more = await outbox.EnqueueManyAsync(connection, null, Enumerable.Range(0, 1000).Select(i => new TestMessage($"auto{i}")), null, Ct);
            Assert.Equal(1000, more.Count);
            Assert.Equal(System.Data.ConnectionState.Open, connection.State);
        }

        Assert.Equal(2000, (await admin.GetStatisticsAsync(Ct)).Pending);
    }

    [Fact]
    public async Task Multi_statement_insert_without_caller_transaction_is_all_or_nothing()
    {
        RequireDatabase(rcsi: false);
        var (services, _) = await CreateAsync(rcsi: false);
        var store = services.GetRequiredService<IOutboxStore>();
        var admin = services.GetRequiredService<IOutboxAdmin>();

        var records = Enumerable.Range(0, 450).Select(i => Record(Guid.NewGuid(), $"r{i}")).ToList();
        records[420] = Record(records[3].Id, "duplicate in the third statement");

        await using var connection = new SqlConnection(fixture.ConnectionString);
        await connection.OpenAsync(Ct);
        await Assert.ThrowsAnyAsync<DbException>(() => store.InsertAsync(connection, null, records, Ct));

        var stats = await admin.GetStatisticsAsync(Ct);
        Assert.Equal(0, stats.Pending);
        Assert.Equal(System.Data.ConnectionState.Open, connection.State);
    }

    [Fact]
    public async Task Delay_of_3650_days_does_not_overflow_DATEADD()
    {
        RequireDatabase(rcsi: false);
        var (services, _) = await CreateAsync(rcsi: false);
        var outbox = services.GetRequiredService<IOutbox>();
        var admin = services.GetRequiredService<IOutboxAdmin>();

        var id = await outbox.EnqueueStandaloneAsync(new TestMessage("far"), new EnqueueOptions { Delay = TimeSpan.FromDays(3649) + TimeSpan.FromMilliseconds(1234) }, Ct);
        var stored = await admin.GetAsync(id, Ct);
        Assert.NotNull(stored);
        var expected = stored.CreatedAt + TimeSpan.FromDays(3649) + TimeSpan.FromMilliseconds(1234);
        Assert.Equal(expected, stored.ScheduledAt);
        Assert.Equal(stored.ScheduledAt, stored.AvailableAt);
        Assert.Equal(TimeSpan.Zero, stored.ScheduledAt.Offset);
    }

    [Theory]
    [InlineData(false, 1, false)]
    [InlineData(false, 250, false)]
    [InlineData(true, 1, false)]
    [InlineData(false, 1, true)]
    [InlineData(true, 3, true)]
    public async Task Null_transaction_while_a_transaction_is_in_progress_is_rejected_with_guidance(bool rcsi, int messages, bool keyed)
    {
        // CR-11 / T-05: documented provider-specific behaviour. SqlClient rejects a command without the connection's pending local
        // transaction (and, above 200 rows or for keyed rows, a second BeginTransaction). DbRelay explains the fix, and the caller's
        // transaction is left untouched and still usable.
        RequireDatabase(rcsi);
        var (services, _) = await CreateAsync(rcsi);
        var outbox = services.GetRequiredService<IOutbox>();
        await using var connection = new SqlConnection(fixture.GetConnectionString(rcsi));
        await connection.OpenAsync(Ct);
        await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(Ct);
        var options = keyed ? new EnqueueOptions { OrderingKey = "order-1" } : null;

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => messages == 1
            ? outbox.EnqueueAsync(connection, null, new TestMessage("x"), options, Ct)
            : outbox.EnqueueManyAsync(connection, null, Enumerable.Range(0, messages).Select(i => new TestMessage($"x{i}")), options, Ct));
        Assert.Contains("Pass that transaction", ex.Message, StringComparison.Ordinal);
        Assert.IsType<InvalidOperationException>(ex.InnerException);

        // The caller's transaction is still theirs and still works.
        Assert.Same(connection, transaction.Connection);
        var id = await outbox.EnqueueAsync(connection, transaction, new TestMessage("y"), cancellationToken: Ct);
        await transaction.CommitAsync(Ct);
        Assert.NotNull(await services.GetRequiredService<IOutboxAdmin>().GetAsync(id, Ct));
    }

    // ---- Locking -----------------------------------------------------------------------------------------------------

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Claim_skips_rows_locked_by_an_in_flight_claim_without_blocking(bool rcsi)
    {
        RequireDatabase(rcsi);
        var (services, schema) = await CreateAsync(rcsi);
        var outbox = services.GetRequiredService<IOutbox>();
        var store = services.GetRequiredService<IOutboxStore>();
        var first = await outbox.EnqueueStandaloneAsync(new TestMessage("first"), new EnqueueOptions { DeliverAt = DateTimeOffset.UtcNow.AddMinutes(-2) }, Ct);
        var second = await outbox.EnqueueStandaloneAsync(new TestMessage("second"), new EnqueueOptions { DeliverAt = DateTimeOffset.UtcNow.AddMinutes(-1) }, Ct);
        var sql = new SqlServerOutboxSql(schema, "outbox_messages");

        // Another worker's claim of the oldest row, still uncommitted (as if its statement were still running).
        await using var holder = new SqlConnection(fixture.GetConnectionString(rcsi));
        await holder.OpenAsync(Ct);
        await using var transaction = (SqlTransaction)await holder.BeginTransactionAsync(Ct);
        var held = new List<Guid>();
        await using (var command = new SqlCommand(sql.Claim, holder, transaction))
        {
            command.Parameters.AddWithValue("@batch_size", 1);
            command.Parameters.AddWithValue("@lock_token", Guid.NewGuid());
            command.Parameters.AddWithValue("@worker_id", "holder");
            command.Parameters.AddWithValue("@lease_ms", 60000L);
            command.Parameters.AddWithValue("@max_payload_bytes", (long)OutboxLimits.BatchPayloadBudgetBytes);
            await using var reader = await command.ExecuteReaderAsync(Ct);
            while (await reader.ReadAsync(Ct))
            {
                held.Add(reader.GetGuid(0));
            }
        }

        Assert.Equal([first], held);

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        timeout.CancelAfter(TimeSpan.FromSeconds(10));
        var started = System.Diagnostics.Stopwatch.StartNew();
        var claimed = await store.ClaimAsync(new ClaimRequest(10, TimeSpan.FromMinutes(1), Guid.NewGuid(), "w"), timeout.Token);
        started.Stop();

        Assert.Equal([second], claimed.Select(m => m.Id)); // the locked row is skipped, not returned twice
        Assert.True(started.Elapsed < TimeSpan.FromSeconds(5), $"Claim took {started.Elapsed}; it should not wait for the other transaction.");

        await transaction.RollbackAsync(Ct);
        var afterRollback = await store.ClaimAsync(new ClaimRequest(10, TimeSpan.FromMinutes(1), Guid.NewGuid(), "w"), Ct);
        Assert.Equal([first], afterRollback.Select(m => m.Id));
        Assert.Equal(1, afterRollback[0].AttemptCount);
    }

    // ---- Execution plans -----------------------------------------------------------------------------------------------

    [Fact]
    public async Task Claim_cleanup_requeue_and_statistics_plans_use_the_filtered_indexes()
    {
        RequireDatabase(rcsi: false);
        var (_, schema) = await CreateAsync(rcsi: false);
        var sql = new SqlServerOutboxSql(schema, "outbox_messages");
        var table = sql.QualifiedTable;

        await using var connection = new SqlConnection(fixture.ConnectionString);
        await connection.OpenAsync(Ct);

        // The four target-framework test processes run in parallel against one (Express) instance; run this heavy test one at a
        // time so plan capture is not distorted by, or timed out behind, another process's 20,000-row seed (session lock, released
        // when the connection closes).
        await connection.ExecuteAsync(
            "DECLARE @r int; EXEC @r = sp_getapplock @Resource = N'dbrelay-sqlserver-tests-plans', @LockMode = N'Exclusive', @LockOwner = N'Session', @LockTimeout = 300000; IF @r < 0 THROW 50000, N'Timed out waiting for the plan test lock.', 1;",
            commandTimeout: 310);

        // 20,000 rows: 2.5% due pending, 2.5% dead-lettered, 95% delivered - a realistic steady state.
        await connection.ExecuteAsync(
            $"""
            WITH n AS (SELECT TOP (20000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS i FROM sys.all_objects a CROSS JOIN sys.all_objects b)
            INSERT INTO {table} ([id], [message_type], [payload], [content_type], [status], [attempt_count], [created_at], [scheduled_at], [available_at], [delivered_at], [dead_lettered_at])
            SELECT NEWID(), N'plan.test', 0x7B7D, N'application/json',
                   CASE WHEN i % 40 = 0 THEN 0 WHEN i % 40 = 1 THEN 3 ELSE 2 END,
                   1, DATEADD(second, -i, SYSUTCDATETIME()), DATEADD(second, -i, SYSUTCDATETIME()), DATEADD(second, -i, SYSUTCDATETIME()),
                   CASE WHEN i % 40 > 1 THEN DATEADD(second, -i, SYSUTCDATETIME()) END,
                   CASE WHEN i % 40 = 1 THEN DATEADD(second, -i, SYSUTCDATETIME()) END
            FROM n
            OPTION (MAX_GRANT_PERCENT = 1); -- test seeding only: keep the grant small on SQL Server Express
            UPDATE STATISTICS {table} WITH FULLSCAN;
            """,
            commandTimeout: 120);

        void AddClaim(SqlCommand cmd)
        {
            cmd.Parameters.Add(new SqlParameter("@batch_size", System.Data.SqlDbType.Int) { Value = 100 });
            cmd.Parameters.Add(new SqlParameter("@lock_token", System.Data.SqlDbType.UniqueIdentifier) { Value = Guid.NewGuid() });
            cmd.Parameters.Add(new SqlParameter("@worker_id", System.Data.SqlDbType.NVarChar, 256) { Value = "plan" });
            cmd.Parameters.Add(new SqlParameter("@lease_ms", System.Data.SqlDbType.BigInt) { Value = 60000L });
            cmd.Parameters.Add(new SqlParameter("@max_payload_bytes", System.Data.SqlDbType.BigInt) { Value = (long)OutboxLimits.BatchPayloadBudgetBytes });
        }

        // ADR 0007: with no keyed row Pending or Processing, phase 1 is the single-index statement that shipped before ordering keys.
        var report = new StringBuilder();
        var claimWithoutKeys = await CaptureActualPlanAsync(connection, "claim-without-keys", sql.Claim, report, AddClaim);

        // ADR 0007: 250 keys with 4 due messages each, and one stuck key whose first message is leased while 2,000 more wait. The
        // waiting rows are the oldest due rows, so every claim walks past them first. Then 250 idle keys for the key cleanup.
        await connection.ExecuteAsync(
            $"""
            WITH n AS (SELECT TOP (1000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS i FROM sys.all_objects a CROSS JOIN sys.all_objects b)
            INSERT INTO {table} ([id], [message_type], [payload], [content_type], [status], [attempt_count], [created_at], [scheduled_at], [available_at], [ordering_key], [ordering_seq])
            SELECT NEWID(), N'plan.test', 0x7B7D, N'application/json', 0, 0, SYSUTCDATETIME(), SYSUTCDATETIME(), DATEADD(second, -CAST(i AS int), SYSUTCDATETIME()),
                   N'order-' + CAST(i % 250 AS nvarchar(10)), (i - 1) / 250 + 1
            FROM n;
            INSERT INTO {table} ([id], [message_type], [payload], [content_type], [status], [attempt_count], [created_at], [scheduled_at], [available_at], [ordering_key], [ordering_seq])
            VALUES (NEWID(), N'plan.test', 0x7B7D, N'application/json', 1, 1, SYSUTCDATETIME(), SYSUTCDATETIME(), DATEADD(hour, 1, SYSUTCDATETIME()), N'stuck', 1);
            WITH n AS (SELECT TOP (2000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS i FROM sys.all_objects a CROSS JOIN sys.all_objects b)
            INSERT INTO {table} ([id], [message_type], [payload], [content_type], [status], [attempt_count], [created_at], [scheduled_at], [available_at], [ordering_key], [ordering_seq])
            SELECT NEWID(), N'plan.test', 0x7B7D, N'application/json', 0, 0, SYSUTCDATETIME(), SYSUTCDATETIME(), DATEADD(second, -CAST(i AS int), DATEADD(day, -2, SYSUTCDATETIME())), N'stuck', i + 1
            FROM n;
            WITH n AS (SELECT TOP (250) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS i FROM sys.all_objects a)
            INSERT INTO {sql.KeysTable} ([ordering_key], [last_seq], [updated_at])
            SELECT N'order-' + CAST(i - 1 AS nvarchar(10)), 4, DATEADD(day, -1, SYSUTCDATETIME()) FROM n
            UNION ALL SELECT N'stuck', 2001, DATEADD(day, -1, SYSUTCDATETIME())
            UNION ALL SELECT N'idle-' + CAST(i AS nvarchar(10)), 7, DATEADD(day, -1, SYSUTCDATETIME()) FROM n;
            UPDATE STATISTICS {table} WITH FULLSCAN;
            UPDATE STATISTICS {sql.KeysTable} WITH FULLSCAN;
            """,
            commandTimeout: 120);

        var claim = await CaptureActualPlanAsync(connection, "claim", sql.Claim, report, AddClaim);

        var cleanup = await CaptureActualPlanAsync(connection, "delete-delivered", sql.DeleteDelivered, report, cmd =>
        {
            cmd.Parameters.Add(new SqlParameter("@max_count", System.Data.SqlDbType.Int) { Value = 1000 });
            cmd.Parameters.Add(new SqlParameter("@older_than_ms", System.Data.SqlDbType.BigInt) { Value = -3_600_000L });
        });

        var requeue = await CaptureActualPlanAsync(connection, "requeue-dead-lettered", sql.RequeueDeadLettered, report, cmd =>
            cmd.Parameters.Add(new SqlParameter("@max_count", System.Data.SqlDbType.Int) { Value = 100 }));

        var statistics = await CaptureActualPlanAsync(connection, "statistics", sql.Statistics, report, _ => { });

        var records = Enumerable.Range(0, SqlServerOutboxSql.MaxInsertRowsPerStatement).Select(i => Record(Guid.NewGuid(), $"plan{i}")).ToList();
        var insert = await CaptureActualPlanAsync(connection, "insert-200", sql.GetInsert(records.Count), report, cmd =>
            SqlServerOutboxStore.AddInsertParameters(cmd.Parameters, records, 0, records.Count));

        var page = await CaptureActualPlanAsync(connection, "admin-query", sql.GetQuery(status: true, messageType: false, createdAfter: false, createdBefore: false), report, cmd =>
        {
            cmd.Parameters.Add(new SqlParameter("@status", System.Data.SqlDbType.TinyInt) { Value = (byte)2 });
            cmd.Parameters.Add(new SqlParameter("@skip", System.Data.SqlDbType.Int) { Value = 100 });
            cmd.Parameters.Add(new SqlParameter("@take", System.Data.SqlDbType.Int) { Value = 100 });
        });

        // ADR 0007: keyed inserts (an existing key, a new key, and the largest single-key statement) and the idle-key cleanup.
        List<OutboxRecord> Keyed(int count, string key) =>
            Enumerable.Range(0, count).Select(i => new OutboxRecord
            {
                Id = Guid.NewGuid(),
                MessageType = "plan.test",
                Payload = Encoding.UTF8.GetBytes($"{{\"text\":\"k{i}\"}}"),
                ContentType = "application/json",
                OrderingKey = key,
            }).ToList();

        void AddKeyed(SqlCommand cmd, List<OutboxRecord> rows, SqlServerOutboxSql.KeyedLayout layout)
        {
            SqlServerOutboxStore.AddInsertParameters(cmd.Parameters, rows, 0, rows.Count);
            for (var g = 0; g < layout.Keys.Count; g++)
            {
                cmd.Parameters.Add(new SqlParameter($"@k{g}", System.Data.SqlDbType.NVarChar, 256) { Value = layout.Keys[g] });
            }
        }

        var existingKey = Keyed(1, "order-7");
        var existingLayout = SqlServerOutboxSql.KeyedLayout.Create(existingKey, 0, 1)!;
        var keyedInsert = await CaptureActualPlanAsync(connection, "insert-keyed-existing-key", sql.GetKeyedInsert(existingLayout), report, cmd => AddKeyed(cmd, existingKey, existingLayout));

        var newKey = Keyed(1, "brand-new-key");
        var newLayout = SqlServerOutboxSql.KeyedLayout.Create(newKey, 0, 1)!;
        var keyedInsertNew = await CaptureActualPlanAsync(connection, "insert-keyed-new-key", sql.GetKeyedInsert(newLayout), report, cmd => AddKeyed(cmd, newKey, newLayout));

        var largest = Keyed(SqlServerOutboxSql.MaxKeyedInsertRowsPerStatement, "order-8");
        var largestLayout = SqlServerOutboxSql.KeyedLayout.Create(largest, 0, largest.Count)!;
        var keyedInsertLargest = await CaptureActualPlanAsync(connection, "insert-keyed-190", sql.GetKeyedInsert(largestLayout), report, cmd => AddKeyed(cmd, largest, largestLayout));

        var idleKeys = await CaptureActualPlanAsync(connection, "delete-idle-keys", sql.DeleteIdleKeys, report, cmd =>
        {
            cmd.Parameters.Add(new SqlParameter("@max_count", System.Data.SqlDbType.Int) { Value = 1000 });
            cmd.Parameters.Add(new SqlParameter("@older_than_ms", System.Data.SqlDbType.BigInt) { Value = -3_600_000L });
        });
        // The 250 keys without messages are gone; keys with Pending or Processing messages, and keys just used, are kept.
        Assert.Equal(0, await connection.ExecuteScalarAsync<int>($"SELECT COUNT(*) FROM {sql.KeysTable} WHERE [ordering_key] LIKE N'idle-%';"));
        Assert.Equal(252, await connection.ExecuteScalarAsync<int>($"SELECT COUNT(*) FROM {sql.KeysTable};")); // order-0 to order-249, stuck, brand-new-key
        Assert.Equal(
            [("brand-new-key", 1L), ("order-7", 5L), ("order-8", 4L + SqlServerOutboxSql.MaxKeyedInsertRowsPerStatement)],
            (await connection.QueryAsync<(string Key, long LastSeq)>(
                $"SELECT [ordering_key], [last_seq] FROM {sql.KeysTable} WHERE [ordering_key] IN (N'brand-new-key', N'order-7', N'order-8') ORDER BY [ordering_key];")).ToList());

        TestContext.Current.TestOutputHelper?.WriteLine(report.ToString());
        var directory = Path.Combine(AppContext.BaseDirectory, "plans");
        Directory.CreateDirectory(directory);
        await File.WriteAllTextAsync(Path.Combine(directory, "plan-operators.txt"), report.ToString(), Ct);

        AssertUsesIndex(claim, "Index Seek", "ix_outbox_messages_claim");
        Assert.DoesNotContain(claim, op => op.Index == "pk_outbox_messages" && op.PhysicalOp.Contains("Scan", StringComparison.Ordinal));
        // ADR 0007: the head check seeks the ordering index (phase 1 and the phase 2 re-check), never scans, and phase 1 needs no
        // sort (the claim-index order is the claim order) and no key lookup (which would hold its S locks for the statement).
        Assert.True(claim.Count(op => op.PhysicalOp == "Index Seek" && op.Index == "ix_outbox_messages_ordering") >= 2, "the head check in both phases seeks ix_outbox_messages_ordering");
        // The form check (IF EXISTS on the ordering index) is the only scan, and it stops at the first row it finds.
        static bool IsFormCheck(PlanOperator op) => op.Statement.StartsWith("IF EXISTS", StringComparison.Ordinal);
        foreach (var formCheck in claim.Concat(claimWithoutKeys).Where(op => IsFormCheck(op) && op.Index == "ix_outbox_messages_ordering"))
        {
            Assert.True(long.Parse(formCheck.ActualRowsRead ?? "0", System.Globalization.CultureInfo.InvariantCulture) <= 1, $"the form check read {formCheck.ActualRowsRead} rows");
        }

        Assert.DoesNotContain(claim, op => !IsFormCheck(op) && op.PhysicalOp.Contains("Scan", StringComparison.Ordinal) && op.Index is not null && op.Index.StartsWith("ix_", StringComparison.Ordinal));
        Assert.DoesNotContain(claim, op => op.PhysicalOp == "Sort" || op.LogicalOp == "Key Lookup" || op.Lookup);
        // Phase 1 (keyed form: candidates c, key and sequence r, U lock l) walked past the 2,000 waiting rows of the stuck key with
        // one ordering-index probe each, and claimed 100.
        var keyedPhase1 = claim.Where(op => op.Statement.StartsWith("INSERT INTO @_claimed", StringComparison.Ordinal)).ToList();
        Assert.Equal(2, keyedPhase1.Count(op => op.PhysicalOp == "Index Seek" && op.Index == "ix_outbox_messages_claim")); // c and l
        Assert.Contains(keyedPhase1, op => op.PhysicalOp == "Clustered Index Seek" && op.Index == "pk_outbox_messages" && !op.Lookup); // r
        var claimProbe = keyedPhase1.Single(op => op.PhysicalOp == "Index Seek" && op.Index == "ix_outbox_messages_ordering");
        Assert.True(long.Parse(claimProbe.ActualExecutions!, System.Globalization.CultureInfo.InvariantCulture) >= 2000, $"head check probes: {claimProbe.ActualExecutions}");
        Assert.Equal("100", keyedPhase1.First(op => op.PhysicalOp == "Top").ActualRows);

        // Without keyed rows, phase 1 is the shipped single-index statement: one claim-index seek and nothing else.
        var plainPhase1 = claimWithoutKeys.Where(op => op.Statement.StartsWith("INSERT INTO @_claimed", StringComparison.Ordinal)).ToList();
        Assert.Equal(["ix_outbox_messages_claim"], plainPhase1.Where(op => op.Index is not null && !op.Index.StartsWith("PK__", StringComparison.Ordinal)).Select(op => op.Index!));
        Assert.Equal("100", plainPhase1.First(op => op.PhysicalOp == "Top").ActualRows);
        Assert.DoesNotContain(claimWithoutKeys, op => op.PhysicalOp == "Sort" || op.Lookup || (!IsFormCheck(op) && op.PhysicalOp.Contains("Scan", StringComparison.Ordinal) && op.Index is not null && !op.Index.StartsWith("PK__", StringComparison.Ordinal)));

        foreach (var plan in new[] { keyedInsert, keyedInsertNew, keyedInsertLargest })
        {
            Assert.Contains(plan, op => op.PhysicalOp == "Clustered Index Insert" && op.Touches("pk_outbox_messages"));
            Assert.DoesNotContain(plan, op => op.PhysicalOp == "Sort"); // the enqueue path needs no memory grant
            Assert.DoesNotContain(plan, op => op.PhysicalOp.Contains("Scan", StringComparison.Ordinal) && op.Index is not null);
        }

        Assert.Contains(keyedInsert, op => op.PhysicalOp == "Clustered Index Update" && op.Touches("pk_outbox_messages_keys"));
        Assert.Contains(keyedInsertNew, op => op.PhysicalOp == "Clustered Index Insert" && op.Touches("pk_outbox_messages_keys"));

        AssertUsesIndex(idleKeys, "Index Seek", "ix_outbox_messages_keys_idle");
        AssertUsesIndex(idleKeys, "Index Seek", "ix_outbox_messages_ordering");
        Assert.Contains(idleKeys, op => op.PhysicalOp == "Clustered Index Seek" && op.Index == "pk_outbox_messages_keys");
        Assert.Contains(idleKeys, op => op.PhysicalOp == "Clustered Index Delete" && op.Touches("pk_outbox_messages_keys"));
        Assert.DoesNotContain(idleKeys, op => op.PhysicalOp.Contains("Scan", StringComparison.Ordinal) && op.Index is not null);
        // The deleted rows are read by key, one seek per picked key, never through a range that is then merged or hashed.
        Assert.DoesNotContain(idleKeys, op => op.PhysicalOp is "Merge Join" or "Hash Match");
        var keySeek = idleKeys.Single(op => op.PhysicalOp == "Clustered Index Seek" && op.Index == "pk_outbox_messages_keys");
        Assert.Equal("250", keySeek.ActualExecutions);
        AssertUsesIndex(cleanup, "Index Seek", "ix_outbox_messages_delivered");
        Assert.Contains(requeue, op => op.Index == "ix_outbox_messages_dead_lettered");
        Assert.Contains(statistics, op => op.Index == "ix_outbox_messages_claim");
        Assert.Contains(statistics, op => op.Index == "ix_outbox_messages_delivered");
        Assert.Contains(statistics, op => op.Index == "ix_outbox_messages_dead_lettered");
        Assert.DoesNotContain(statistics, op => op.Index == "pk_outbox_messages");
        Assert.Contains(page, op => op.PhysicalOp == "Clustered Index Seek" && op.Index == "pk_outbox_messages"); // page rows fetched by key
        Assert.Contains(insert, op => op.PhysicalOp == "Clustered Index Insert");
        Assert.DoesNotContain(insert, op => op.PhysicalOp == "Sort"); // the enqueue path needs no memory grant
    }

    private sealed record PlanOperator(
        int Depth, string PhysicalOp, string LogicalOp, string? Index, string? EstimatedRows, string? ActualRows, string? ActualRowsRead,
        string? ActualExecutions = null, bool Lookup = false, string Statement = "")
    {
        /// <summary>True when the operator touches <paramref name="index"/> (a write operator lists every index it maintains).</summary>
        public bool Touches(string index) => Index is not null && Index.Split(',').Contains(index, StringComparer.Ordinal);
    }

    private static void AssertUsesIndex(IReadOnlyList<PlanOperator> plan, string physicalOp, string index) =>
        Assert.Contains(plan, op => op.PhysicalOp == physicalOp && op.Index == index);

    private static async Task<IReadOnlyList<PlanOperator>> CaptureActualPlanAsync(
        SqlConnection connection, string name, string sql, StringBuilder report, Action<SqlCommand> addParameters)
    {
        await connection.ExecuteAsync("SET STATISTICS XML ON;");
        var plans = new List<string>();
        try
        {
            await using var command = new SqlCommand(sql, connection) { CommandTimeout = 120 };
            addParameters(command);
            await using var reader = await command.ExecuteReaderAsync(Ct);
            do
            {
                if (reader.FieldCount == 1 && reader.GetName(0).Contains("Showplan", StringComparison.OrdinalIgnoreCase))
                {
                    while (await reader.ReadAsync(Ct))
                    {
                        plans.Add(reader.GetString(0));
                    }
                }
                else
                {
                    while (await reader.ReadAsync(Ct))
                    {
                    }
                }
            }
            while (await reader.NextResultAsync(Ct));
        }
        finally
        {
            await connection.ExecuteAsync("SET STATISTICS XML OFF;");
        }

        var operators = new List<PlanOperator>();
        report.AppendLine(System.Globalization.CultureInfo.InvariantCulture, $"== {name} (actual plan) ==");
        foreach (var plan in plans)
        {
            var document = XDocument.Parse(plan);
            var directory = Path.Combine(AppContext.BaseDirectory, "plans");
            Directory.CreateDirectory(directory);
            await File.WriteAllTextAsync(Path.Combine(directory, $"{name}-{plans.IndexOf(plan)}.sqlplan"), plan, Ct);
            foreach (var statement in document.Descendants(Showplan + "StmtSimple"))
            {
                var root = statement.Element(Showplan + "QueryPlan")?.Element(Showplan + "RelOp");
                if (root is null)
                {
                    continue;
                }

                report.AppendLine(System.Globalization.CultureInfo.InvariantCulture, $"-- statement: {Shorten(statement.Attribute("StatementText")?.Value)}");
                var grant = statement.Element(Showplan + "QueryPlan")?.Element(Showplan + "MemoryGrantInfo");
                if (grant is not null)
                {
                    report.AppendLine(System.Globalization.CultureInfo.InvariantCulture,
                        $"   memory grant KB: requested={grant.Attribute("RequestedMemory")?.Value} granted={grant.Attribute("GrantedMemory")?.Value} used={grant.Attribute("MaxUsedMemory")?.Value} wait_ms={grant.Attribute("GrantWaitTime")?.Value}");
                }
                Walk(root, 0, Shorten(statement.Attribute("StatementText")?.Value) ?? string.Empty);
            }
        }

        return operators;

        void Walk(XElement relOp, int depth, string statementText)
        {
            var objects = relOp.Elements().SelectMany(e => e.Elements(Showplan + "Object"))
                .Select(o => o.Attribute("Index")?.Value?.Trim('[', ']')).Where(i => i is not null).Distinct().ToList();
            var runtime = relOp.Element(Showplan + "RunTimeInformation")?.Elements(Showplan + "RunTimeCountersPerThread").ToList() ?? [];
            var actualRows = runtime.Count == 0 ? null : runtime.Sum(r => long.Parse(r.Attribute("ActualRows")?.Value ?? "0", System.Globalization.CultureInfo.InvariantCulture)).ToString(System.Globalization.CultureInfo.InvariantCulture);
            var rowsRead = runtime.Count == 0 || runtime.All(r => r.Attribute("ActualRowsRead") is null)
                ? null
                : runtime.Sum(r => long.Parse(r.Attribute("ActualRowsRead")?.Value ?? "0", System.Globalization.CultureInfo.InvariantCulture)).ToString(System.Globalization.CultureInfo.InvariantCulture);
            var executions = runtime.Count == 0
                ? null
                : runtime.Sum(r => long.Parse(r.Attribute("ActualExecutions")?.Value ?? "0", System.Globalization.CultureInfo.InvariantCulture)).ToString(System.Globalization.CultureInfo.InvariantCulture);
            var lookup = relOp.Element(Showplan + "IndexScan")?.Attribute("Lookup")?.Value is "1" or "true";
            var op = new PlanOperator(
                depth,
                relOp.Attribute("PhysicalOp")?.Value ?? "?",
                relOp.Attribute("LogicalOp")?.Value ?? "?",
                objects.Count == 0 ? null : string.Join(",", objects),
                relOp.Attribute("EstimateRows")?.Value,
                actualRows,
                rowsRead,
                executions,
                lookup,
                statementText);
            operators.Add(op);
            report.AppendLine(System.Globalization.CultureInfo.InvariantCulture,
                $"{new string(' ', depth * 2)}{op.PhysicalOp} [{op.LogicalOp}]{(op.Lookup ? " (lookup)" : string.Empty)}{(op.Index is null ? string.Empty : " on " + op.Index)} est={op.EstimatedRows} actual={op.ActualRows ?? "-"}{(op.ActualRowsRead is null ? string.Empty : " read=" + op.ActualRowsRead)}{(op.ActualExecutions is null ? string.Empty : " execs=" + op.ActualExecutions)}");
            foreach (var child in relOp.Descendants(Showplan + "RelOp").Where(c => c.Ancestors(Showplan + "RelOp").First() == relOp))
            {
                Walk(child, depth + 1, statementText);
            }
        }

        static string? Shorten(string? text)
        {
            if (text is null)
            {
                return null;
            }

            var flat = string.Join(' ', text.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries));
            return flat.Length <= 160 ? flat : flat[..160] + "...";
        }
    }

    // ---- Helpers -----------------------------------------------------------------------------------------------------

    // ---- Lock behaviour under concurrency (BA-07) -------------------------------------------------------------------------

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Concurrent_claims_batches_stale_acknowledgements_and_cleanup_never_deadlock(bool rcsi)
    {
        // BA-07: a batch item whose token is stale still requests a U lock on its row, so batches can wait on each other and on
        // claims. The review found no cycle by reasoning; this stress test looks for one. The provider retries deadlock victims
        // silently (error 1205), so the test asserts the store's own count of deadlock retries.
        RequireDatabase(rcsi);
        var (services, schema) = await CreateAsync(rcsi);
        var store = services.GetRequiredService<IOutboxStore>();
        var batchStore = (IOutboxBatchStore)store;


        const int MessageCount = 600;
        var ids = new List<Guid>();
        for (var chunk = 0; chunk < MessageCount / 200; chunk++)
        {
            var records = Enumerable.Range(0, 200).Select(i => Record(Guid.NewGuid(), $"s{chunk}-{i}")).ToList();
            await store.InsertStandaloneAsync(records, Ct);
            ids.AddRange(records.Select(r => r.Id));
        }

        var delivered = new ConcurrentDictionary<Guid, int>();
        var errors = new ConcurrentQueue<Exception>();
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        stop.CancelAfter(TimeSpan.FromSeconds(120));
        var done = 0;

        async Task WorkerAsync(int seed)
        {
            var random = new Random(seed);
            while (Volatile.Read(ref done) == 0 && !stop.IsCancellationRequested)
            {
                try
                {
                    var token = Guid.NewGuid();
                    var claimed = await store.ClaimAsync(new ClaimRequest(random.Next(5, 40), TimeSpan.FromMilliseconds(800), token, $"w{seed}"), stop.Token);
                    if (claimed.Count == 0)
                    {
                        await Task.Delay(20, stop.Token);
                        continue;
                    }

                    // About a third of the batches outlive their 800 ms lease, so other workers reclaim them and these tokens go stale.
                    await Task.Delay(random.Next(0, 1200), stop.Token);
                    var items = claimed.Select(m => new OutboxAcknowledgement(m.Id, token)).OrderBy(_ => random.Next()).ToList();
                    if (random.Next(4) == 0)
                    {
                        // The same message twice in one call, with a stale token: a dispatcher can hold both a stale and a current
                        // acknowledgement for one message.
                        items.Insert(random.Next(items.Count + 1), new OutboxAcknowledgement(items[random.Next(items.Count)].MessageId, Guid.NewGuid()));
                    }
                    var action = random.Next(100);
                    if (action < 70)
                    {
                        foreach (var pair in await batchStore.MarkDeliveredBatchAsync(items, stop.Token))
                        {
                            delivered.AddOrUpdate(pair.MessageId, 1, (_, n) => n + 1);
                        }
                    }
                    else if (action < 85)
                    {
                        await batchStore.ReleaseBatchAsync(items, stop.Token);
                    }
                    else if (action < 95)
                    {
                        if (await store.MarkDeliveredAsync(items[0].MessageId, token, stop.Token))
                        {
                            delivered.AddOrUpdate(items[0].MessageId, 1, (_, n) => n + 1);
                        }

                        foreach (var pair in await batchStore.MarkDeliveredBatchAsync(items.Skip(1).ToList() is { Count: > 0 } rest ? rest : items, stop.Token))
                        {
                            delivered.AddOrUpdate(pair.MessageId, 1, (_, n) => n + 1);
                        }
                    }
                    else
                    {
                        foreach (var item in items)
                        {
                            await store.ScheduleRetryAsync(item.MessageId, token, TimeSpan.Zero, "stress retry", stop.Token);
                        }
                    }
                }
                catch (OperationCanceledException) when (stop.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception ex)
                {
                    errors.Enqueue(ex);
                }
            }
        }

        async Task CleanupAsync()
        {
            while (Volatile.Read(ref done) == 0 && !stop.IsCancellationRequested)
            {
                try
                {
                    // A realistic retention: longer than any acknowledgement can arrive after its delivery (lease 800 ms + pause
                    // 1.2 s). With a zero retention, cleanup deletes rows that late, stale acknowledgements are still locking in a
                    // different order, which can deadlock (retried); docs/configuration.md says to keep retention above the lease.
                    await store.DeleteDeliveredAsync(TimeSpan.FromSeconds(5), 50, stop.Token);

                    // Finish on the recorded deliveries. GetStatisticsAsync uses READPAST on SQL Server (a monitoring query), so a
                    // row locked by an in-flight update is not counted and "0 pending" could be seen too early.
                    if (delivered.Count == MessageCount)
                    {
                        Volatile.Write(ref done, 1);
                    }

                    await Task.Delay(150, stop.Token);
                }
                catch (OperationCanceledException) when (stop.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception ex)
                {
                    errors.Enqueue(ex);
                }
            }
        }

        await Task.WhenAll(Enumerable.Range(0, 8).Select(WorkerAsync).Append(CleanupAsync()));

        Assert.Empty(errors);
        Assert.Equal(1, Volatile.Read(ref done)); // finished, not timed out
        Assert.Equal(ids.Order(), delivered.Keys.Order()); // every message delivered exactly once by token-guarded updates
        Assert.All(delivered.Values, count => Assert.Equal(1, count));
        var stats = await store.GetStatisticsAsync(Ct); // all updates have finished, so nothing is locked now
        Assert.Equal(0, stats.Pending + stats.Processing);

        // Every participant in this test is this store, so every deadlock has a victim here, and the store counts its retries.
        var retries = ((SqlServerOutboxStore)store).DeadlockRetries;
        TestContext.Current.TestOutputHelper?.WriteLine($"deadlock retries: {retries}");
        Assert.Equal(0, retries);
    }

    private void RequireDatabase(bool rcsi) => Assert.SkipWhen(fixture.GetSkipReason(rcsi) is not null, fixture.GetSkipReason(rcsi) ?? string.Empty);

    private static string NewSchema() => DbRelay.Testing.TestSchemaNames.New("p");

    private ServiceProvider Build(string connectionString, string schema, Action<DbRelayBuilder> useStorage)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbRelay(relay =>
        {
            useStorage(relay);
            relay.DisableDispatcher();
        });
        var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateOnBuild = true, ValidateScopes = true });
        lock (_created)
        {
            _created.Add((provider, connectionString, schema));
        }

        return provider;
    }

    private async Task<(ServiceProvider Services, string Schema)> CreateAsync(bool rcsi)
    {
        var schema = NewSchema();
        var connectionString = fixture.GetConnectionString(rcsi)!;
        var services = Build(connectionString, schema, relay => relay.UseSqlServer(connectionString, o => o.Schema = schema));
        await services.GetRequiredService<IOutboxSchemaManager>().EnsureCreatedAsync(Ct);
        return (services, schema);
    }

    private static OutboxRecord Record(Guid id, string text) => new()
    {
        Id = id,
        MessageType = "provider.test",
        Payload = Encoding.UTF8.GetBytes($"{{\"text\":\"{text}\"}}"),
        ContentType = "application/json",
    };
}
