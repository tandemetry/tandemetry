\set ON_ERROR_STOP on
\getenv migrate_password POSTGRES_MIGRATE_PASSWORD
\getenv serve_password POSTGRES_SERVE_PASSWORD

BEGIN;

SELECT 'CREATE ROLE tandemetry_migrate LOGIN'
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'tandemetry_migrate') \gexec
SELECT 'CREATE ROLE tandemetry_serve LOGIN'
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'tandemetry_serve') \gexec

ALTER ROLE tandemetry_migrate WITH LOGIN PASSWORD :'migrate_password';
ALTER ROLE tandemetry_serve WITH LOGIN PASSWORD :'serve_password';

SELECT format('ALTER DATABASE %I OWNER TO tandemetry_migrate', current_database()) \gexec
SELECT format('REVOKE TEMPORARY ON DATABASE %I FROM PUBLIC', current_database()) \gexec
SELECT 'ALTER SCHEMA migrations OWNER TO tandemetry_migrate'
WHERE EXISTS (SELECT FROM pg_namespace WHERE nspname = 'migrations') \gexec
SELECT format('ALTER TABLE %I.%I OWNER TO tandemetry_migrate', schemaname, tablename)
FROM pg_tables
WHERE schemaname IN ('public', 'migrations') AND tableowner <> 'tandemetry_migrate' \gexec

GRANT USAGE ON SCHEMA public TO tandemetry_serve;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO tandemetry_serve;
ALTER DEFAULT PRIVILEGES FOR ROLE tandemetry_migrate IN SCHEMA public
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO tandemetry_serve;

COMMIT;
