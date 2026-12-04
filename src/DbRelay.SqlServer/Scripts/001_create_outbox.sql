-- DbRelay SQL Server outbox schema, version 2 (SQL Server 2019+, Azure SQL).
--
-- Idempotent and additive: every statement only adds an object or a nullable column that does not exist yet, or moves the
-- recorded version forward. Nothing is ever dropped or rewritten, so the script is safe to run repeatedly. On an existing
-- version 1 schema it adds the version 2 objects (ADR 0007) and keeps every row.
-- {{schema}} and {{table}} are replaced with the configured SqlServerOutboxOptions.Schema and TableName
-- (defaults: dbrelay and outbox_messages). IOutboxSchemaManager.GetCreateScript() returns this script with the names filled in.
-- Batches are separated by GO, so the script can be run with sqlcmd or SSMS. Filtered indexes require
-- QUOTED_IDENTIFIER and ANSI_NULLS ON (sqlcmd defaults QUOTED_IDENTIFIER to OFF unless -I is passed).
SET ANSI_NULLS ON;
SET QUOTED_IDENTIFIER ON;
GO

IF SCHEMA_ID(N'{{schema}}') IS NULL
    EXEC(N'CREATE SCHEMA [{{schema}}]');
GO

-- sequence: clustered, ever-increasing key. Message IDs (UUIDv7 or caller-supplied) do not sort sequentially as
-- uniqueidentifier, so they get a unique nonclustered index instead of the clustered key.
-- All times are UTC from SYSUTCDATETIME(), truncated to milliseconds.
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

-- Lookup by message ID (admin, lock-token guarded transitions) and duplicate-ID rejection.
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE [object_id] = OBJECT_ID(N'[{{schema}}].[{{table}}]') AND [name] = N'ux_{{table}}_id')
    CREATE UNIQUE NONCLUSTERED INDEX [ux_{{table}}_id] ON [{{schema}}].[{{table}}] ([id]);
GO

-- Claim: only claimable rows (Pending, Processing with a lease), ordered by available_at.
-- Queries must use the literal predicate [status] IN (0, 1) (or a subset of it) to match the filter.
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE [object_id] = OBJECT_ID(N'[{{schema}}].[{{table}}]') AND [name] = N'ix_{{table}}_claim')
    CREATE NONCLUSTERED INDEX [ix_{{table}}_claim] ON [{{schema}}].[{{table}}] ([available_at]) INCLUDE ([status])
        WHERE [status] IN (0, 1);
GO

-- Retention cleanup of delivered rows (literal predicate [status] = 2).
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE [object_id] = OBJECT_ID(N'[{{schema}}].[{{table}}]') AND [name] = N'ix_{{table}}_delivered')
    CREATE NONCLUSTERED INDEX [ix_{{table}}_delivered] ON [{{schema}}].[{{table}}] ([delivered_at])
        WHERE [status] = 2;
GO

-- Dead-letter inspection and bulk requeue, oldest first (literal predicate [status] = 3).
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

-- Version 2 (ADR 0007): per-key ordering.
-- Adding a nullable column without a default changes only metadata (no row is rewritten); existing rows keep NULL, which
-- means "no key". The ordering sequence is assigned at enqueue, in commit order per key.
IF COL_LENGTH(N'[{{schema}}].[{{table}}]', N'ordering_key') IS NULL
    ALTER TABLE [{{schema}}].[{{table}}] ADD [ordering_key] nvarchar(256) NULL;
GO

IF COL_LENGTH(N'[{{schema}}].[{{table}}]', N'ordering_seq') IS NULL
    ALTER TABLE [{{schema}}].[{{table}}] ADD [ordering_seq] bigint NULL;
GO

-- Claim-side head check: the earlier Pending or Processing rows of a key. Queries must use the literal predicate
-- [status] IN (0, 1) AND [ordering_key] IS NOT NULL to match the filter. On a large existing table this build blocks writes
-- while it runs; to avoid that, create the index beforehand with the same name and definition plus WITH (ONLINE = ON) where
-- the edition supports it, and this statement then skips it.
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE [object_id] = OBJECT_ID(N'[{{schema}}].[{{table}}]') AND [name] = N'ix_{{table}}_ordering')
    CREATE NONCLUSTERED INDEX [ix_{{table}}_ordering] ON [{{schema}}].[{{table}}] ([ordering_key], [ordering_seq]) INCLUDE ([status])
        WHERE [status] IN (0, 1) AND [ordering_key] IS NOT NULL;
GO

-- One row per ordering key. Enqueuing with a key locks the key's row until the enqueuing transaction ends and reserves the
-- next sequence numbers, so concurrent transactions for one key get them in commit order.
-- IGNORE_DUP_KEY: the first use of a key inserts its row, and two transactions can race to do so. With this option the
-- loser's insert waits for the winner and is then discarded with an informational message (3604, severity 10) instead of
-- failing with a duplicate key error, and the loser updates the winner's row. The alternative, a MERGE or UPDATE under
-- HOLDLOCK, takes key-range locks that make a new key wait for every open transaction that added a nearby new key.
IF OBJECT_ID(N'[{{schema}}].[{{table}}_keys]', N'U') IS NULL
    CREATE TABLE [{{schema}}].[{{table}}_keys] (
        [ordering_key] nvarchar(256) NOT NULL,
        [last_seq]     bigint        NOT NULL,
        [updated_at]   datetime2(3)  NOT NULL CONSTRAINT [df_{{table}}_keys_updated_at] DEFAULT (SYSUTCDATETIME()),
        CONSTRAINT [pk_{{table}}_keys] PRIMARY KEY CLUSTERED ([ordering_key]) WITH (IGNORE_DUP_KEY = ON)
    );
GO

-- Cleanup of keys that have been idle for longer than the retention period.
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE [object_id] = OBJECT_ID(N'[{{schema}}].[{{table}}_keys]') AND [name] = N'ix_{{table}}_keys_idle')
    CREATE NONCLUSTERED INDEX [ix_{{table}}_keys_idle] ON [{{schema}}].[{{table}}_keys] ([updated_at]);
GO

UPDATE [{{schema}}].[schema_version] SET [version] = 2, [applied_at] = SYSUTCDATETIME()
WHERE [component] = N'outbox:{{table}}' AND [version] < 2;
GO
