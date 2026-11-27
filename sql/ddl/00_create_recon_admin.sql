DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'recon_admin') THEN
        CREATE ROLE recon_admin WITH LOGIN PASSWORD 'change_me_local_dev';
    END IF;
END
$$;

GRANT ALL PRIVILEGES ON DATABASE remitly_recon TO recon_admin;

ALTER SCHEMA raw OWNER TO recon_admin;
ALTER SCHEMA staging OWNER TO recon_admin;
ALTER SCHEMA intermediate OWNER TO recon_admin;
ALTER SCHEMA marts OWNER TO recon_admin;

DO $$
DECLARE
    r RECORD;
BEGIN
    FOR r IN
        SELECT tablename
        FROM pg_tables
        WHERE schemaname = 'raw'
    LOOP
        EXECUTE format('ALTER TABLE raw.%I OWNER TO recon_admin;', r.tablename);
    END LOOP;
END
$$;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_class WHERE relkind = 'S' AND relname = 'quarantine_records_quarantine_id_seq') THEN
        ALTER SEQUENCE raw.quarantine_records_quarantine_id_seq OWNER TO recon_admin;
    END IF;
END
$$;
