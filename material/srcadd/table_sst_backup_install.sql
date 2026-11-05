-- Apply in the target database after deploying the matching GaussDB binary.
-- For a fresh kvstore extension upgrade the same definitions are included
-- in kvstore--1.0--1.1.sql.
CREATE OR REPLACE FUNCTION pg_catalog.pg_backup_table_ssts(bigint, bigint, text)
RETURNS bool
AS '$libdir/plpgsql', 'pg_backup_table_ssts'
LANGUAGE C STRICT VOLATILE NOT FENCED;
