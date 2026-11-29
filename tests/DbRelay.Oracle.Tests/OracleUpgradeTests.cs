using Dapper;
using DbRelay.Storage;
using DbRelay.Storage.Conformance;
using Microsoft.Extensions.DependencyInjection;
using static DbRelay.Oracle.Tests.OracleTestHelpers;

namespace DbRelay.Oracle.Tests;

/// <summary>
/// Schema version 1 (DbRelay 0.3) to version 2 (ADR 0007): <c>EnsureCreatedAsync</c> only adds objects and keeps every existing row
/// and its state.
/// </summary>
public sealed class OracleUpgradeTests(OracleFixture fixture)
{
    /// <summary>The version 1 create block exactly as DbRelay 0.3.0 shipped it (header comments and the SQL*Plus <c>/</c> removed).</summary>
    private const string Version1Block =
        """
        DECLARE
            PROCEDURE run(p_sql IN VARCHAR2) IS
            BEGIN
                EXECUTE IMMEDIATE p_sql;
            EXCEPTION
                WHEN OTHERS THEN
                    IF SQLCODE NOT IN (-955, -1408, -2260, -2261, -2264) THEN
                        RAISE;
                    END IF;
            END;
        BEGIN
            -- No session settings are changed: the session may be pooled and shared with the application. EnsureCreatedAsync retries
            -- the whole script when a concurrent instance's DDL holds a lock (ORA-00054, ORA-04020, ORA-04021).
            run('CREATE TABLE {{table}} (
                ID               RAW(16)            NOT NULL,
                MESSAGE_TYPE     NVARCHAR2(256)     NOT NULL,
                DESTINATION      NVARCHAR2(512)     NULL,
                PAYLOAD          BLOB               NOT NULL,
                CONTENT_TYPE     NVARCHAR2(128)     NOT NULL,
                HEADERS          NCLOB              NULL,
                CORRELATION_ID   NVARCHAR2(128)     NULL,
                CAUSATION_ID     NVARCHAR2(128)     NULL,
                STATUS           NUMBER(1)          DEFAULT 0 NOT NULL,
                ATTEMPT_COUNT    NUMBER(10)         DEFAULT 0 NOT NULL,
                CREATED_AT       TIMESTAMP(6)       DEFAULT SYS_EXTRACT_UTC(SYSTIMESTAMP) NOT NULL,
                SCHEDULED_AT     TIMESTAMP(6)       NOT NULL,
                AVAILABLE_AT     TIMESTAMP(6)       NOT NULL,
                LOCK_TOKEN       RAW(16)            NULL,
                LOCKED_BY        NVARCHAR2(256)     NULL,
                LAST_ATTEMPT_AT  TIMESTAMP(6)       NULL,
                DELIVERED_AT     TIMESTAMP(6)       NULL,
                DEAD_LETTERED_AT TIMESTAMP(6)       NULL,
                LAST_ERROR       NCLOB              NULL,
                CONSTRAINT "{{pk}}" PRIMARY KEY (ID),
                CONSTRAINT "{{ck_status}}" CHECK (STATUS BETWEEN 0 AND 3),
                CONSTRAINT "{{ck_id}}" CHECK (LENGTH(RAWTOHEX(ID)) = 32)
            )');

            -- Claiming: due pending and leased rows, oldest AVAILABLE_AT first. The second key column splits the statistics count.
            run('CREATE INDEX {{ix_claim}} ON {{table}} (CASE WHEN STATUS IN (0, 1) THEN AVAILABLE_AT END, CASE WHEN STATUS IN (0, 1) THEN STATUS END)');

            -- Retention cleanup of delivered rows.
            run('CREATE INDEX {{ix_cleanup}} ON {{table}} (CASE WHEN STATUS = 2 THEN DELIVERED_AT END)');

            -- Dead-letter inspection and bulk requeue (oldest first).
            run('CREATE INDEX {{ix_dead}} ON {{table}} (CASE WHEN STATUS = 3 THEN DEAD_LETTERED_AT END)');

            run('CREATE TABLE {{version_table}} (
                COMPONENT  VARCHAR2(128 CHAR) NOT NULL,
                VERSION    NUMBER(10)         NOT NULL,
                APPLIED_AT TIMESTAMP(6)       DEFAULT SYS_EXTRACT_UTC(SYSTIMESTAMP) NOT NULL,
                CONSTRAINT "PK_DBRELAY_SCHEMA_VERSION" PRIMARY KEY (COMPONENT)
            )');

            BEGIN
                EXECUTE IMMEDIATE 'INSERT INTO {{version_table}} (COMPONENT, VERSION) SELECT ''outbox:{{table_name}}'', 1 FROM DUAL '
                    || 'WHERE NOT EXISTS (SELECT 1 FROM {{version_table}} WHERE COMPONENT = ''outbox:{{table_name}}'')';
            EXCEPTION
                WHEN DUP_VAL_ON_INDEX THEN
                    NULL;
            END;

            COMMIT;
        END;
        """;

    private static readonly Guid PendingId = Guid.Parse("00000000-0000-0000-0000-000000000001");
    private static readonly Guid LeasedId = Guid.Parse("00000000-0000-0000-0000-000000000002");
    private static readonly Guid DeliveredId = Guid.Parse("00000000-0000-0000-0000-000000000003");
    private static readonly Guid DeadId = Guid.Parse("00000000-0000-0000-0000-000000000004");
    private static readonly Guid LeaseToken = Guid.Parse("10000000-0000-0000-0000-00000000000a");

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>The 0.3.0 block for the default table in <paramref name="schema"/>, with its placeholders replaced as 0.3.0 did.</summary>
    private static string Version1For(string schema)
    {
        var owner = Quote(schema);
        return Version1Block
            .Replace("\r\n", "\n", StringComparison.Ordinal)
            .Replace("{{table}}", owner + ".\"OUTBOX_MESSAGES\"", StringComparison.Ordinal)
            .Replace("{{table_name}}", "OUTBOX_MESSAGES", StringComparison.Ordinal)
            .Replace("{{version_table}}", owner + ".\"DBRELAY_SCHEMA_VERSION\"", StringComparison.Ordinal)
            .Replace("{{pk}}", "PK_OUTBOX_MESSAGES", StringComparison.Ordinal)
            .Replace("{{ck_status}}", "CK_OUTBOX_MESSAGES_STATUS", StringComparison.Ordinal)
            .Replace("{{ck_id}}", "CK_OUTBOX_MESSAGES_ID", StringComparison.Ordinal)
            .Replace("{{ix_claim}}", owner + ".\"IX_OUTBOX_MESSAGES_CLAIM\"", StringComparison.Ordinal)
            .Replace("{{ix_cleanup}}", owner + ".\"IX_OUTBOX_MESSAGES_CLEANUP\"", StringComparison.Ordinal)
            .Replace("{{ix_dead}}", owner + ".\"IX_OUTBOX_MESSAGES_DEAD\"", StringComparison.Ordinal);
    }

    [Fact]
    public async Task EnsureCreated_upgrades_a_version_1_schema_and_keeps_its_rows()
    {
        Assert.SkipWhen(fixture.SkipReason is not null, fixture.SkipReason ?? string.Empty);
        var schema = NewSchemaName();
        await CreateSchemaAsync(fixture, schema);
        var table = Quote(schema) + ".\"OUTBOX_MESSAGES\"";
        try
        {
            await using (var connection = await fixture.OpenAsync())
            {
                var block = Version1For(schema);
                Assert.DoesNotContain("{{", block, StringComparison.Ordinal);
                await connection.ExecuteAsync(block);

                // Rows written by 0.3.0: one pending, one leased, one delivered, one dead-lettered.
                await connection.ExecuteAsync(
                    $"""
                    INSERT INTO {table} (ID, MESSAGE_TYPE, PAYLOAD, CONTENT_TYPE, STATUS, ATTEMPT_COUNT, SCHEDULED_AT, AVAILABLE_AT,
                                         LOCK_TOKEN, LOCKED_BY, DELIVERED_AT, DEAD_LETTERED_AT, LAST_ERROR)
                    VALUES (:Id, 'conformance.test', TO_BLOB(HEXTORAW('7B7D')), 'application/json', :Status, :Attempts,
                            SYS_EXTRACT_UTC(SYSTIMESTAMP) - INTERVAL '1' MINUTE,
                            SYS_EXTRACT_UTC(SYSTIMESTAMP) + NUMTODSINTERVAL(:AvailableInSeconds, 'SECOND'),
                            :LockToken, :LockedBy,
                            CASE WHEN :Delivered = 1 THEN SYS_EXTRACT_UTC(SYSTIMESTAMP) END,
                            CASE WHEN :Dead = 1 THEN SYS_EXTRACT_UTC(SYSTIMESTAMP) END,
                            :LastError)
                    """,
                    new[]
                    {
                        Row(PendingId, status: 0, attempts: 0, availableInSeconds: -60),
                        Row(LeasedId, status: 1, attempts: 1, availableInSeconds: 3600, lockToken: LeaseToken, lockedBy: "worker-0.3"),
                        Row(DeliveredId, status: 2, attempts: 1, availableInSeconds: 0, delivered: 1),
                        Row(DeadId, status: 3, attempts: 5, availableInSeconds: 0, dead: 1, lastError: "poison"),
                    });
                Assert.Equal(1, await connection.ExecuteScalarAsync<int>(
                    $"SELECT VERSION FROM {Quote(schema)}.\"DBRELAY_SCHEMA_VERSION\" WHERE COMPONENT = 'outbox:OUTBOX_MESSAGES'"));
            }

            var services = new ServiceCollection();
            services.AddLogging();
            services.AddDbRelay(relay =>
            {
                relay.UseOracle(fixture.ConnectionString, o => o.Schema = schema);
                relay.DisableDispatcher();
            });
            await using var provider = services.BuildServiceProvider();
            var store = provider.GetRequiredService<IOutboxStore>();

            // Until it is upgraded, the version 1 schema fails the health check: it has no ordering index.
            var notUpgraded = await Assert.ThrowsAsync<InvalidOperationException>(() => store.CheckHealthAsync(Ct));
            Assert.Contains("IX_OUTBOX_MESSAGES_ORDERING", notUpgraded.Message, StringComparison.Ordinal);

            await provider.GetRequiredService<IOutboxSchemaManager>().EnsureCreatedAsync(Ct);
            await provider.GetRequiredService<IOutboxSchemaManager>().EnsureCreatedAsync(Ct); // idempotent on version 2
            await store.CheckHealthAsync(Ct);

            await using (var connection = await fixture.OpenAsync())
            {
                Assert.Equal(2, await connection.ExecuteScalarAsync<int>(
                    $"SELECT VERSION FROM {Quote(schema)}.\"DBRELAY_SCHEMA_VERSION\" WHERE COMPONENT = 'outbox:OUTBOX_MESSAGES'"));

                // Every row and its state are kept, and the new columns are not backfilled.
                Assert.Equal(4, await connection.ExecuteScalarAsync<int>($"SELECT COUNT(*) FROM {table}"));
                foreach (var (id, status, attempts) in new[] { (PendingId, 0, 0), (LeasedId, 1, 1), (DeliveredId, 2, 1), (DeadId, 3, 5) })
                {
                    var row = await connection.QuerySingleAsync<(int Status, int Attempts)>(
                        $"SELECT STATUS, ATTEMPT_COUNT FROM {table} WHERE ID = :Id", new { Id = id.ToByteArray() });
                    Assert.Equal((status, attempts), row);
                }

                Assert.Equal(0, await connection.ExecuteScalarAsync<int>(
                    $"SELECT COUNT(*) FROM {table} WHERE ORDERING_KEY IS NOT NULL OR ORDERING_SEQ IS NOT NULL"));

                // The columns the upgrade added have the same types as a new table's.
                var columns = (await connection.QueryAsync<(string Column, string Type, int? Precision, int CharLength)>(
                    "SELECT COLUMN_NAME, DATA_TYPE, DATA_PRECISION, CHAR_LENGTH FROM ALL_TAB_COLUMNS " +
                    "WHERE OWNER = :Owner AND TABLE_NAME = 'OUTBOX_MESSAGES' AND COLUMN_NAME IN ('ORDERING_KEY', 'ORDERING_SEQ')",
                    new { Owner = schema.ToUpperInvariant() })).ToDictionary(c => c.Column);
                Assert.Equal(("NVARCHAR2", 256), (columns["ORDERING_KEY"].Type, columns["ORDERING_KEY"].CharLength));
                Assert.Equal(("NUMBER", (int?)19), (columns["ORDERING_SEQ"].Type, columns["ORDERING_SEQ"].Precision));
                Assert.Equal(1, await connection.ExecuteScalarAsync<int>(
                    "SELECT COUNT(*) FROM ALL_TABLES WHERE OWNER = :Owner AND TABLE_NAME = 'OUTBOX_MESSAGES_KEYS'",
                    new { Owner = schema.ToUpperInvariant() }));
            }

            // The old pending row is claimable, the old leased row is still leased to its 0.3 worker, and keys work on the upgraded
            // table.
            var admin = provider.GetRequiredService<IOutboxAdmin>();
            Assert.Null((await admin.GetAsync(PendingId, Ct))!.OrderingKey);
            var keyed = await provider.GetRequiredService<IOutbox>().EnqueueStandaloneAsync(
                new TestMessage("new"), new EnqueueOptions { OrderingKey = "order-1" }, Ct);
            var claimed = await store.ClaimAsync(new ClaimRequest(10, TimeSpan.FromMinutes(1), Guid.NewGuid(), "upgrade-test"), Ct);
            Assert.Equal(new[] { PendingId, keyed }.Order(), claimed.Select(m => m.Id).Order());
            Assert.Equal(1L, claimed.Single(m => m.Id == keyed).OrderingSequence);
            Assert.Null(claimed.Single(m => m.Id == PendingId).OrderingSequence);

            Assert.True(await store.MarkDeliveredAsync(LeasedId, LeaseToken, Ct)); // its lock token still guards it
            Assert.True(await admin.RequeueAsync(DeadId, Ct));
        }
        finally
        {
            await DropSchemaAsync(fixture, schema);
        }
    }

    private static object Row(
        Guid id, int status, int attempts, int availableInSeconds, Guid? lockToken = null, string? lockedBy = null, int delivered = 0, int dead = 0,
        string? lastError = null) =>
        new
        {
            Id = id.ToByteArray(),
            Status = status,
            Attempts = attempts,
            AvailableInSeconds = availableInSeconds,
            LockToken = lockToken?.ToByteArray(),
            LockedBy = lockedBy,
            Delivered = delivered,
            Dead = dead,
            LastError = lastError,
        };
}
