-- 1. Create isolated Medallion & Analytics schemas
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS intermediate;
CREATE SCHEMA IF NOT EXISTS marts;

-- 2. Create & configure sandboxed read-only role for the AI Triage Agent
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'recon_agent_readonly') THEN
        CREATE ROLE recon_agent_readonly WITH LOGIN PASSWORD 'change_me_readonly';
    END IF;

    -- Enforce statement timeout on the AI agent role to prevent runaway queries
    ALTER ROLE recon_agent_readonly SET statement_timeout = '15s';
EXCEPTION
    WHEN insufficient_privilege THEN
        RAISE NOTICE 'Skipping role DDL for recon_agent_readonly (current user lacks CREATEROLE/ADMIN).';
END
$$;

-- 3. Grant read-only usage across analytics schemas (zero INSERT/UPDATE/DELETE/DROP)
DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'recon_agent_readonly') THEN
        GRANT CONNECT ON DATABASE remitly_recon TO recon_agent_readonly;
        GRANT USAGE ON SCHEMA raw, staging, intermediate, marts TO recon_agent_readonly;
        GRANT SELECT ON ALL TABLES IN SCHEMA raw, staging, intermediate, marts TO recon_agent_readonly;

        ALTER DEFAULT PRIVILEGES IN SCHEMA raw, staging, intermediate, marts
            GRANT SELECT ON TABLES TO recon_agent_readonly;
    END IF;
EXCEPTION
    WHEN insufficient_privilege THEN
        RAISE NOTICE 'Skipping database-level GRANT for recon_agent_readonly (insufficient_privilege).';
END
$$;
