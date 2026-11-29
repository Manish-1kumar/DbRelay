-- DbRelay MySQL / MariaDB outbox schema, version 2. MySQL 8.0 and later (including Aurora MySQL 3), MariaDB 10.11 and later.
--
-- Idempotent and additive: CREATE TABLE IF NOT EXISTS with the indexes inline, guarded version 1 to 2 steps that only add a
-- column or an index, and INSERT IGNORE. Nothing is ever dropped or rewritten, so the script is safe to run repeatedly. On an
-- existing version 1 table it adds the version 2 objects (ADR 0007) and keeps every row.
--
-- The database (MySQL's schema) must already exist: DbRelay never creates databases. DDL commits implicitly.
--
-- IOutboxSchemaManager.GetCreateScript() returns this script with the placeholders below replaced by the configured, validated
-- names. To run it by hand, replace:
--   {{table}}          quoted, optionally database-qualified outbox table   (default `outbox_messages`)
--   {{table_name}}     outbox table name                                    (default outbox_messages)
--   {{keys}}           quoted, optionally database-qualified key table      (default `outbox_messages_keys`)
--   {{version_table}}  quoted, optionally database-qualified version table  (default `dbrelay_schema_version`)
--   {{database}}       the database as an SQL expression                    (default DATABASE(), or 'name' when Schema is set)
--   {{ix_claim}}       claim index name                                     (default ix_outbox_messages_claim)
--   {{ix_cleanup}}     retention cleanup index name                         (default ix_outbox_messages_cleanup)
--   {{ix_dead}}        dead-letter index name                               (default ix_outbox_messages_dead)
--   {{ix_ordering}}    ordering (head check) index name                     (default ix_outbox_messages_ordering)
--   {{ix_keys_idle}}   idle key cleanup index name                          (default ix_outbox_messages_keys_idle)
--
-- Neither engine has partial indexes. The indexes are on virtual generated columns that are NULL for rows of other statuses, and
-- DbRelay's statements filter and order on those columns, so each lookup reads only the rows it needs.
--
-- payload_size is stored once at insert, so a claim can apply its payload budget without reading the payloads (MY-01).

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
    -- Version 2 (ADR 0007), in the order the upgrade below appends them, so new and upgraded tables look the same.
    ordering_key     VARCHAR(256) NULL,
    ordering_seq     BIGINT       NULL,
    head_key         VARCHAR(256) AS (CASE WHEN status IN (0, 1) THEN ordering_key END) VIRTUAL,
    PRIMARY KEY (id),
    -- Claiming: due pending and leased rows, oldest available_at first. status splits the statistics count from the index.
    KEY `{{ix_claim}}` (claim_at, status),
    -- Retention cleanup of delivered rows.
    KEY `{{ix_cleanup}}` (cleanup_at),
    -- Dead-letter inspection and bulk requeue (oldest first).
    KEY `{{ix_dead}}` (dead_at),
    -- Claim-side head check: the Pending and Processing rows of each ordering key, by sequence (ADR 0007).
    KEY `{{ix_ordering}}` (head_key, ordering_seq),
    -- Unnamed: MySQL names it <table>_chk_1 and renames it with the table, so re-creating the table after a RENAME TABLE
    -- never collides with the old constraint (MY-09).
    CHECK (status BETWEEN 0 AND 3)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_bin;

-- Version 1 to version 2 (ADR 0007). MySQL has no ADD COLUMN IF NOT EXISTS, so each step looks in information_schema first and
-- runs its ALTER TABLE only when the object is missing. On a new table every step does nothing. The new columns are nullable and
-- are not backfilled: existing rows have no ordering key. Adding the columns is a metadata change on current servers. Building
-- the index reads the table, so run the upgrade on a large table when it is quiet.
--
-- The steps keep their statement in a user variable. To run this script through MySqlConnector or Connector/NET, set
-- AllowUserVariables=true in that tool's connection string. EnsureCreatedAsync does not need it: it runs the same checks and
-- statements itself.
-- dbrelay:upgrade-begin
SET @dbrelay_ddl = IF(EXISTS (SELECT 1 FROM information_schema.COLUMNS
        WHERE TABLE_SCHEMA = {{database}} AND TABLE_NAME = '{{table_name}}' AND COLUMN_NAME = 'ordering_key'),
    'DO 0',
    'ALTER TABLE {{table}} ADD COLUMN ordering_key VARCHAR(256) NULL');
PREPARE dbrelay_ddl FROM @dbrelay_ddl;
EXECUTE dbrelay_ddl;
DEALLOCATE PREPARE dbrelay_ddl;

SET @dbrelay_ddl = IF(EXISTS (SELECT 1 FROM information_schema.COLUMNS
        WHERE TABLE_SCHEMA = {{database}} AND TABLE_NAME = '{{table_name}}' AND COLUMN_NAME = 'ordering_seq'),
    'DO 0',
    'ALTER TABLE {{table}} ADD COLUMN ordering_seq BIGINT NULL');
PREPARE dbrelay_ddl FROM @dbrelay_ddl;
EXECUTE dbrelay_ddl;
DEALLOCATE PREPARE dbrelay_ddl;

SET @dbrelay_ddl = IF(EXISTS (SELECT 1 FROM information_schema.COLUMNS
        WHERE TABLE_SCHEMA = {{database}} AND TABLE_NAME = '{{table_name}}' AND COLUMN_NAME = 'head_key'),
    'DO 0',
    'ALTER TABLE {{table}} ADD COLUMN head_key VARCHAR(256) AS (CASE WHEN status IN (0, 1) THEN ordering_key END) VIRTUAL');
PREPARE dbrelay_ddl FROM @dbrelay_ddl;
EXECUTE dbrelay_ddl;
DEALLOCATE PREPARE dbrelay_ddl;

SET @dbrelay_ddl = IF(EXISTS (SELECT 1 FROM information_schema.STATISTICS
        WHERE TABLE_SCHEMA = {{database}} AND TABLE_NAME = '{{table_name}}' AND INDEX_NAME = '{{ix_ordering}}'),
    'DO 0',
    'ALTER TABLE {{table}} ADD INDEX `{{ix_ordering}}` (head_key, ordering_seq)');
PREPARE dbrelay_ddl FROM @dbrelay_ddl;
EXECUTE dbrelay_ddl;
DEALLOCATE PREPARE dbrelay_ddl;

SET @dbrelay_ddl = NULL;
-- dbrelay:upgrade-end

-- One row per ordering key (ADR 0007). Enqueuing with a key locks the key's row until the enqueuing transaction ends and reserves
-- the next sequence numbers, so concurrent transactions for one key get them in commit order. The name is <table>_keys, at most
-- 63 characters for the longest (58-character) table name.
CREATE TABLE IF NOT EXISTS {{keys}} (
    ordering_key VARCHAR(256) NOT NULL,
    last_seq     BIGINT       NOT NULL,
    updated_at   DATETIME(6)  NOT NULL DEFAULT (UTC_TIMESTAMP(6)),
    PRIMARY KEY (ordering_key),
    -- Cleanup of keys that have been idle for longer than the retention period.
    KEY `{{ix_keys_idle}}` (updated_at)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_bin;

CREATE TABLE IF NOT EXISTS {{version_table}} (
    component  VARCHAR(128) NOT NULL,
    version    INT          NOT NULL,
    applied_at DATETIME(6)  NOT NULL,
    PRIMARY KEY (component)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_bin;

INSERT IGNORE INTO {{version_table}} (component, version, applied_at) VALUES ('outbox:{{table_name}}', 2, UTC_TIMESTAMP(6));

-- Forward only: a version 1 row moves to 2, and a later version is left alone.
UPDATE {{version_table}} SET version = 2, applied_at = UTC_TIMESTAMP(6) WHERE component = 'outbox:{{table_name}}' AND version < 2;
