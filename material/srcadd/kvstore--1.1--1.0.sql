/* contrib/kvstore/kvstore--1.1--1.0.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION kvstore UPDATE TO '1.0'" to load this file. \quit

-- ==================== Restore existing function ====================

CREATE OR REPLACE FUNCTION pg_catalog.pg_cvw_kvstore_set_upto_csn(name, int8)
RETURNS bool
AS '$libdir/plpgsql', 'pg_cvw_kvstore_set_upto_csn'
LANGUAGE C STRICT STABLE NOT FENCED;

-- ==================== Backup KVStore functions ====================

DROP FUNCTION IF EXISTS pg_catalog.pgxc_group_add_roach_subscription(oid, oid);
DROP FUNCTION IF EXISTS pg_catalog.pg_create_csn_barrier(bigint, bigint, text);
DROP FUNCTION IF EXISTS pg_catalog.gs_reset_roach_information();

-- ==================== Drop Restore KVStore functions ====================

DROP FUNCTION IF EXISTS pg_catalog.pgxc_restore_kv_from_backup(int8, oid, oid, int8, int4);
DROP FUNCTION IF EXISTS pg_catalog.pg_restore_kv_from_backup(int8, oid, oid, int8, int4);
DROP FUNCTION IF EXISTS pg_catalog.pg_backup_table_ssts(bigint, bigint, text);
DROP FUNCTION IF EXISTS pg_catalog.pgxc_shutdown_restore_kvstore();
DROP FUNCTION IF EXISTS pg_catalog.pg_shutdown_restore_kvstore();
DROP FUNCTION IF EXISTS pg_catalog.pgxc_restore_kvstore_start_up(int8);
DROP FUNCTION IF EXISTS pg_catalog.pg_restore_kvstore_start_up(int8);
