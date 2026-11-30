-- DbRelay PostgreSQL outbox schema, version 2.
--
-- Idempotent and additive: every statement uses IF NOT EXISTS / ON CONFLICT DO NOTHING, a catalog check, or only moves the
-- version forward, and nothing is ever dropped or rewritten, so the script is safe to run repeatedly. On an up-to-date schema it
-- takes no lock on the outbox or key table. On an existing version 1 schema it adds the version 2 objects (ADR 0007) and keeps
-- every row.
--
-- IOutboxSchemaManager.GetCreateScript() returns this script with the placeholders below replaced by the configured,
-- validated names. To run it by hand, replace:
--   {{schema}}        schema name                    (default dbrelay)
--   {{table}}         outbox table name              (default outbox_messages)
--   {{ck_status}}     status check constraint name   (default ck_outbox_messages_status)
--   {{ix_claim}}      claim index name               (default ix_outbox_messages_claim)
--   {{ix_cleanup}}    retention cleanup index name   (default ix_outbox_messages_cleanup)
--   {{ix_dead}}       dead-letter index name         (default ix_outbox_messages_dead)
--   {{ix_ordering}}   ordering index name            (default ix_outbox_messages_ordering)
--   {{keys}}          ordering key table name        (default outbox_messages_keys)
--   {{ix_keys_idle}}  idle key cleanup index name    (default ix_outbox_messages_keys_idle)

CREATE SCHEMA IF NOT EXISTS "{{schema}}";

CREATE TABLE IF NOT EXISTS "{{schema}}"."{{table}}" (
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
    CONSTRAINT "{{ck_status}}" CHECK (status BETWEEN 0 AND 3)
);

-- Indexes and columns on existing tables are created inside a catalog check. CREATE INDEX IF NOT EXISTS and ADD COLUMN IF NOT
-- EXISTS take their table lock before they check, so on an up-to-date schema they would still wait for every open transaction
-- that wrote to the table, and make new writers queue behind them (review KO-03). The checks take no lock.
DO $$
BEGIN
    -- Claiming: status IN (0, 1) AND available_at <= now() ORDER BY available_at. Pending and leased rows share one range.
    IF to_regclass('"{{schema}}"."{{ix_claim}}"') IS NULL THEN
        CREATE INDEX IF NOT EXISTS "{{ix_claim}}" ON "{{schema}}"."{{table}}" (available_at) WHERE status IN (0, 1);
    END IF;

    -- Retention cleanup of delivered rows.
    IF to_regclass('"{{schema}}"."{{ix_cleanup}}"') IS NULL THEN
        CREATE INDEX IF NOT EXISTS "{{ix_cleanup}}" ON "{{schema}}"."{{table}}" (delivered_at) WHERE status = 2;
    END IF;

    -- Dead-letter inspection and bulk requeue (oldest first).
    IF to_regclass('"{{schema}}"."{{ix_dead}}"') IS NULL THEN
        CREATE INDEX IF NOT EXISTS "{{ix_dead}}" ON "{{schema}}"."{{table}}" (dead_lettered_at) WHERE status = 3;
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS "{{schema}}".schema_version (
    component  text         PRIMARY KEY,
    version    integer      NOT NULL,
    applied_at timestamptz  NOT NULL DEFAULT now()
);

INSERT INTO "{{schema}}".schema_version (component, version) VALUES ('outbox:{{table}}', 1) ON CONFLICT (component) DO NOTHING;

-- Version 2 (ADR 0007): per-key ordering. Nullable columns without a default are a catalog-only change (no table rewrite);
-- existing rows keep NULL, which means "no key". On a large or busy table, see "Upgrading" in docs/ordering.md: add the columns
-- and build the index yourself first, and this block then skips them.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                   WHERE attrelid = '"{{schema}}"."{{table}}"'::regclass AND attname = 'ordering_key' AND NOT attisdropped) THEN
        ALTER TABLE "{{schema}}"."{{table}}" ADD COLUMN IF NOT EXISTS ordering_key text NULL;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                   WHERE attrelid = '"{{schema}}"."{{table}}"'::regclass AND attname = 'ordering_seq' AND NOT attisdropped) THEN
        ALTER TABLE "{{schema}}"."{{table}}" ADD COLUMN IF NOT EXISTS ordering_seq bigint NULL;
    END IF;

    -- Claim-side head check: the earlier Pending or Processing rows of a key.
    IF to_regclass('"{{schema}}"."{{ix_ordering}}"') IS NULL THEN
        CREATE INDEX IF NOT EXISTS "{{ix_ordering}}" ON "{{schema}}"."{{table}}" (ordering_key, ordering_seq)
            WHERE status IN (0, 1) AND ordering_key IS NOT NULL;
    END IF;
END $$;

-- One row per ordering key. Enqueuing with a key locks the key's row until the enqueuing transaction ends and reserves the
-- next sequence numbers, so concurrent transactions for one key get them in commit order.
CREATE TABLE IF NOT EXISTS "{{schema}}"."{{keys}}" (
    ordering_key text         PRIMARY KEY,
    last_seq     bigint       NOT NULL,
    updated_at   timestamptz  NOT NULL DEFAULT now()
);

-- Cleanup of keys that have been idle for longer than the retention period.
DO $$
BEGIN
    IF to_regclass('"{{schema}}"."{{ix_keys_idle}}"') IS NULL THEN
        CREATE INDEX IF NOT EXISTS "{{ix_keys_idle}}" ON "{{schema}}"."{{keys}}" (updated_at);
    END IF;
END $$;

UPDATE "{{schema}}".schema_version SET version = 2, applied_at = now() WHERE component = 'outbox:{{table}}' AND version < 2;
