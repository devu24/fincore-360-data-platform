
-- ============================================================
-- FINCORE 360
-- PHASE 2: POSTGRESQL CDC CONFIGURATION
-- Purpose:
-- 1. Create a dedicated Debezium user
-- 2. Grant read permissions
-- 3. Create a PostgreSQL publication
-- ============================================================

-- STEP 1: Create the dedicated CDC user.
-- REPLICATION allows Debezium to read PostgreSQL WAL changes.

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_roles
        WHERE rolname = 'fincore_cdc'
    ) THEN
        CREATE ROLE fincore_cdc
            WITH LOGIN REPLICATION;
    ELSE
        ALTER ROLE fincore_cdc
            WITH LOGIN REPLICATION;
    END IF;
END
$$;

-- STEP 2: Allow the CDC user to connect to our database.

GRANT CONNECT ON DATABASE fincore_dev
TO fincore_cdc;

-- STEP 3: Allow access to our source schemas.

GRANT USAGE ON SCHEMA banking, cards, lending, audit
TO fincore_cdc;

-- STEP 4: Allow reading existing source tables.

GRANT SELECT ON ALL TABLES IN SCHEMA banking
TO fincore_cdc;

GRANT SELECT ON ALL TABLES IN SCHEMA cards
TO fincore_cdc;

GRANT SELECT ON ALL TABLES IN SCHEMA lending
TO fincore_cdc;

GRANT SELECT ON ALL TABLES IN SCHEMA audit
TO fincore_cdc;

-- STEP 5: Grant SELECT on future tables created by fincore_admin.

ALTER DEFAULT PRIVILEGES FOR ROLE fincore_admin
IN SCHEMA banking
GRANT SELECT ON TABLES TO fincore_cdc;

ALTER DEFAULT PRIVILEGES FOR ROLE fincore_admin
IN SCHEMA cards
GRANT SELECT ON TABLES TO fincore_cdc;

ALTER DEFAULT PRIVILEGES FOR ROLE fincore_admin
IN SCHEMA lending
GRANT SELECT ON TABLES TO fincore_cdc;

ALTER DEFAULT PRIVILEGES FOR ROLE fincore_admin
IN SCHEMA audit
GRANT SELECT ON TABLES TO fincore_cdc;

-- STEP 6: Create a publication for the source tables.
-- A publication tells PostgreSQL which tables to expose for logical CDC.

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_publication
        WHERE pubname = 'fincore_publication'
    ) THEN
        CREATE PUBLICATION fincore_publication
        FOR TABLE
            banking.customers,
            banking.accounts,
            banking.transactions,
            cards.credit_cards,
            cards.card_transactions,
            lending.loans,
            lending.loan_repayments,
            audit.source_audit;
    END IF;
END
$$;

-- STEP 7: Display publication details.

SELECT
    pubname,
    pubowner::regrole AS publication_owner,
    puballtables
FROM pg_publication
WHERE pubname = 'fincore_publication';

-- STEP 8: Display tables included in the publication.

SELECT
    schemaname,
    tablename
FROM pg_publication_tables
WHERE pubname = 'fincore_publication'
ORDER BY schemaname, tablename;
