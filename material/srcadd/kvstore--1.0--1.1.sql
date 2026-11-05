/* contrib/kvstore/kvstore--1.0--1.1.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION kvstore UPDATE TO '1.1'" to load this file. \quit

-- ==================== Modify existing function ====================

CREATE OR REPLACE FUNCTION pg_catalog.pg_cvw_kvstore_set_upto_csn(name, int8)
RETURNS bool
AS '$libdir/plpgsql', 'pg_cvw_kvstore_set_upto_csn'
LANGUAGE C STABLE NOT FENCED;

-- ==================== Restore KVStore functions ====================

CREATE OR REPLACE FUNCTION pg_catalog.pgxc_restore_kvstore_start_up(int8)
RETURNS bool
AS '$libdir/plpgsql', 'pgxc_restore_kvstore_start_up'
LANGUAGE C STRICT STABLE NOT FENCED;

CREATE OR REPLACE FUNCTION pg_catalog.pg_restore_kvstore_start_up(int8)
RETURNS bool
AS '$libdir/plpgsql', 'pg_restore_kvstore_start_up'
LANGUAGE C STRICT STABLE NOT FENCED;

CREATE OR REPLACE FUNCTION pg_catalog.pgxc_shutdown_restore_kvstore()
RETURNS bool
AS '$libdir/plpgsql', 'pgxc_shutdown_restore_kvstore'
LANGUAGE C STRICT STABLE NOT FENCED;

CREATE OR REPLACE FUNCTION pg_catalog.pg_shutdown_restore_kvstore()
RETURNS bool
AS '$libdir/plpgsql', 'pg_shutdown_restore_kvstore'
LANGUAGE C STRICT STABLE NOT FENCED;

CREATE OR REPLACE FUNCTION pg_catalog.pgxc_restore_kv_from_backup(int8, oid, oid, int8, int4)
RETURNS bool
AS '$libdir/plpgsql', 'pgxc_restore_kv_from_backup'
LANGUAGE C STRICT STABLE NOT FENCED;

CREATE OR REPLACE FUNCTION pg_catalog.pg_restore_kv_from_backup(int8, oid, oid, int8, int4)
RETURNS bool
AS '$libdir/plpgsql', 'pg_restore_kv_from_backup'
LANGUAGE C STRICT STABLE NOT FENCED;

-- ==================== Backup KVStore functions ====================

CREATE OR REPLACE FUNCTION pg_catalog.pg_backup_table_ssts(bigint, bigint, text)
RETURNS bool
AS '$libdir/plpgsql', 'pg_backup_table_ssts'
LANGUAGE C STRICT VOLATILE NOT FENCED;

CREATE OR REPLACE FUNCTION pg_catalog.pgxc_group_add_roach_subscription(oid, oid)
RETURNS bool
AS '$libdir/plpgsql', 'pgxc_group_add_roach_subscription'
LANGUAGE C STRICT STABLE NOT FENCED;

CREATE OR REPLACE FUNCTION pg_catalog.pg_create_csn_barrier(csn bigint, oldest_xmin bigint, barrier_name text)
RETURNS void
AS '$libdir/plpgsql', 'pg_create_csn_barrier'
LANGUAGE C STRICT VOLATILE NOT FENCED;

CREATE OR REPLACE FUNCTION pg_catalog.gs_reset_roach_information()
RETURNS void
AS '$libdir/plpgsql', 'gs_reset_roach_information'
LANGUAGE C STRICT VOLATILE NOT FENCED;
