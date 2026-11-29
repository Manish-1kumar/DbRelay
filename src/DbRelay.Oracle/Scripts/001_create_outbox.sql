-- DbRelay Oracle outbox schema, version 2. Oracle Database 19c and later.
--
-- Idempotent and additive: each object is created in its own EXECUTE IMMEDIATE, and "already exists" errors (ORA-00955,
-- ORA-01408, ORA-01430, ORA-02260, ORA-02261, ORA-02264) are ignored. Nothing is ever removed or rewritten, so the script is
-- safe to run repeatedly, including by several instances at once. On an existing version 1 schema (DbRelay 0.1 to 0.3) it adds
-- the version 2 objects (ADR 0007) and keeps every row: the two new columns are nullable and are not backfilled. Text columns
-- are NVARCHAR2 and NCLOB, which are Unicode whatever the database character set.
--
-- The schema (user) must already exist: DbRelay never creates users. Run as that user, or as a user that may create tables
-- and indexes in it (and, to upgrade a version 1 schema, add columns to the outbox table). Oracle commits DDL implicitly.
--
-- IOutboxSchemaManager.GetCreateScript() returns this script with the placeholders below replaced by the configured,
-- validated, upper-case names. To run it by hand (for example in SQL*Plus or SQLcl), replace:
--   {{table}}          quoted, optionally schema-qualified outbox table   (default "OUTBOX_MESSAGES")
--   {{table_name}}     outbox table name                                  (default OUTBOX_MESSAGES)
--   {{owner}}          the outbox table's owner, as a SQL expression      (default SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA'))
--   {{version_table}}  quoted, optionally schema-qualified version table  (default "DBRELAY_SCHEMA_VERSION")
--   {{pk}}             primary key constraint name                        (default PK_OUTBOX_MESSAGES)
--   {{ck_status}}      status check constraint name                       (default CK_OUTBOX_MESSAGES_STATUS)
--   {{ck_id}}          ID length check constraint name                    (default CK_OUTBOX_MESSAGES_ID)
--   {{ix_claim}}       quoted, optionally schema-qualified claim index    (default "IX_OUTBOX_MESSAGES_CLAIM")
--   {{ix_cleanup}}     quoted, optionally schema-qualified cleanup index  (default "IX_OUTBOX_MESSAGES_CLEANUP")
--   {{ix_dead}}        quoted, optionally schema-qualified dead index     (default "IX_OUTBOX_MESSAGES_DEAD")
--   {{ix_ordering}}    quoted, optionally schema-qualified ordering index (default "IX_OUTBOX_MESSAGES_ORDERING")
--   {{keys}}           quoted, optionally schema-qualified key table      (default "OUTBOX_MESSAGES_KEYS")
--   {{pk_keys}}        key table primary key constraint name              (default PK_OUTBOX_MESSAGES_KEYS)
--   {{ix_keys_idle}}   quoted, optionally schema-qualified idle key index (default "IX_OUTBOX_MESSAGES_KEYS_IDLE")
--
-- Oracle has no partial indexes. The indexes are function-based: rows of other statuses map to NULL keys, and a key that is
-- entirely NULL is not stored, so each index holds only the rows its query needs. DbRelay's statements repeat the exact same
-- CASE expressions so that the optimizer can use them.
DECLARE
    PROCEDURE run(p_sql IN VARCHAR2) IS
    BEGIN
        EXECUTE IMMEDIATE p_sql;
    EXCEPTION
        WHEN OTHERS THEN
            IF SQLCODE NOT IN (-955, -1408, -1430, -2260, -2261, -2264) THEN
                RAISE;
            END IF;
    END;

    -- Whether the outbox table already has the column. Checked first, so that on a schema already at version 2 the table
    -- definition is never touched again: adding a column needs an exclusive lock on a table that is in use.
    FUNCTION has_column(p_column IN VARCHAR2) RETURN BOOLEAN IS
        v_count PLS_INTEGER;
    BEGIN
        SELECT COUNT(*) INTO v_count FROM ALL_TAB_COLUMNS
         WHERE OWNER = {{owner}} AND TABLE_NAME = '{{table_name}}' AND COLUMN_NAME = p_column;
        RETURN v_count > 0;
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
        ORDERING_KEY     NVARCHAR2(256)     NULL,
        ORDERING_SEQ     NUMBER(19)         NULL,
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

    -- Version 2 (ADR 0007): per-key ordering. A table created above already has both columns; a version 1 table gets them
    -- here. A nullable column without a default changes only the data dictionary: existing rows are not rewritten and read as
    -- NULL, which means "no key".
    IF NOT has_column('ORDERING_KEY') THEN
        run('ALTER TABLE {{table}} ADD (ORDERING_KEY NVARCHAR2(256) NULL)');
    END IF;

    IF NOT has_column('ORDERING_SEQ') THEN
        run('ALTER TABLE {{table}} ADD (ORDERING_SEQ NUMBER(19) NULL)');
    END IF;

    -- Claim-side head check: the earlier pending and leased rows of a key. Rows without a key, and rows of other statuses, map
    -- to NULL keys and are not stored. On a large existing table this build blocks writes while it runs; it can be built
    -- beforehand with the same name and definition (ONLINE where the edition allows it), and this statement then skips it.
    run('CREATE INDEX {{ix_ordering}} ON {{table}} (CASE WHEN STATUS IN (0, 1) THEN ORDERING_KEY END, CASE WHEN STATUS IN (0, 1) THEN ORDERING_SEQ END)');

    -- One row per ordering key. Enqueuing with a key locks the key's row until the enqueuing transaction ends and reserves the
    -- next sequence numbers, so concurrent transactions for one key get them in commit order.
    run('CREATE TABLE {{keys}} (
        ORDERING_KEY     NVARCHAR2(256)     NOT NULL,
        LAST_SEQ         NUMBER(19)         NOT NULL,
        UPDATED_AT       TIMESTAMP(6)       DEFAULT SYS_EXTRACT_UTC(SYSTIMESTAMP) NOT NULL,
        CONSTRAINT "{{pk_keys}}" PRIMARY KEY (ORDERING_KEY)
    )');

    -- Cleanup of keys that have been idle for longer than the retention period.
    run('CREATE INDEX {{ix_keys_idle}} ON {{keys}} (UPDATED_AT)');

    -- Forward only, and only once every version 2 object exists.
    EXECUTE IMMEDIATE 'UPDATE {{version_table}} SET VERSION = 2, APPLIED_AT = SYS_EXTRACT_UTC(SYSTIMESTAMP) '
        || 'WHERE COMPONENT = ''outbox:{{table_name}}'' AND VERSION < 2';

    COMMIT;
END;
/
