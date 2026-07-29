---------------------
-- TestCase Name  : clsm_redis_readonly
-- TestCase No    : 1
-- TestCase Level : L1
-- Description    : logical cluster insert mode redistribute for clsm
-- Modified By    : g00881635, 2024-12-26
---------------------
set enable_light_proxy = false;
set enable_fast_query_shipping = off;
set enable_roundrobin_random_start = false;
set max_query_retry_times = 0;
CREATE SCHEMA clsm_redis_readonly;
SET current_schema = clsm_redis_readonly;
-- prepare
CREATE OR REPLACE FUNCTION batch_modify_pgxcclass(
  old_group_name name,
  new_group_name name
)
RETURNS void
LANGUAGE plpgsql
AS $$
DECLARE
  oids_var int[];
BEGIN
  SELECT pg_lsm_elastic_obtain_nodeids(new_group_name) INTO oids_var;

  PERFORM * FROM pg_catalog.pgxc_parallel_query(
    'all', format('SELECT pg_lsm_elastic_modify_pgxcclass(%L, %L, %L)', old_group_name, new_group_name, oids_var), true
    ) AS (result boolean) where result = true;
END $$;
\! /ssd2/wx1485003/projects/build/regress/tmp_check/install//mppdb_temp_install/bin/gsql -p 48666 -d regression -q -c "DROP SCHEMA IF EXISTS scheduler CASCADE;" 2>/ssd2/wx1485003/projects/build/regress/tmp_check/clsm_redis_readonly.log
\! /ssd2/wx1485003/projects/build/regress/tmp_check/install//mppdb_temp_install/bin/gsql -p 48666 -d postgres -q -c "DROP SCHEMA IF EXISTS scheduler CASCADE;" 2>/ssd2/wx1485003/projects/build/regress/tmp_check/clsm_redis_readonly.log
-- START RESIZE: write group resieze from (dn1,dn2) to (dn1, dn2, dn4)
-- STEP1: temporarily create an expanded node group
set xc_maintenance_mode = on;
CREATE NODE GROUP dst_resize_group WITH(datanode1, datanode2, datanode4) distribute from write_group;
set xc_maintenance_mode = off;
-- create test TABLE
--hstore + lsm + hash
CREATE TABLE redis_opt_clsm_hash (a int primary key, b int) WITH (ORIENTATION = COLUMN, COLVERSION = 3.0, CLSM_MODE=ALL, enable_hstore_opt=on)
    DISTRIBUTE BY hash(a) TO GROUP dst_resize_group;
NOTICE:  CREATE TABLE / PRIMARY KEY will create implicit index "redis_opt_clsm_hash_pkey" for table "redis_opt_clsm_hash"
--hstore + lsm + hash + part
CREATE TABLE redis_opt_clsm_hash_part (a int, b int, PRIMARY KEY(a, b)) WITH (ORIENTATION = COLUMN, COLVERSION = 3.0, CLSM_MODE=ALL, enable_hstore_opt=on)
DISTRIBUTE BY hash(a) TO GROUP dst_resize_group
PARTITION BY RANGE(b) (
    PARTITION P1 VALUES LESS THAN(20),
    PARTITION P2 VALUES LESS THAN(40),
    PARTITION P3 VALUES LESS THAN(MAXVALUE)
);
NOTICE:  CREATE TABLE / PRIMARY KEY will create implicit index "redis_opt_clsm_hash_part_pkey" for table "redis_opt_clsm_hash_part"
-- check node_ids
select array_length(node_ids, 1) AS node_ids_num FROM pgxc_class where options = 'L';
 node_ids_num 
--------------
            3
            3
(2 rows)

--TODO: AtExecSubCluster need to modify to satify moving data on OBS
set enable_cluster_resize = on;
ALTER TABLE redis_opt_clsm_hash TO GROUP write_group;
ALTER TABLE redis_opt_clsm_hash_part TO GROUP write_group;
set enable_cluster_resize = off;
UPDATE pgxc_class SET redistributed='n';
--insert data
\parallel on
insert into redis_opt_clsm_hash values (generate_series(1, 15), 1);
insert into redis_opt_clsm_hash_part values(generate_series(0, 15), generate_series(0,15));
insert into redis_opt_clsm_hash_part values(generate_series(51,66), generate_series(51,66));
\parallel off
-- data in cu
select hstore_full_merge('redis_opt_clsm_hash');
 hstore_full_merge 
-------------------
                10
(1 row)

select hstore_full_merge('redis_opt_clsm_hash_part');
 hstore_full_merge 
-------------------
                21
(1 row)

-- data in delta table
insert into redis_opt_clsm_hash values (generate_series(16, 24), 1);
-- delete for form deletebitmap
delete from redis_opt_clsm_hash where a = 2;
delete from redis_opt_clsm_hash_part where a = 2;
-- check data OK
select count(*) from redis_opt_clsm_hash;
 count 
-------
    23
(1 row)

select count(*) from redis_opt_clsm_hash_part;
 count 
-------
    31
(1 row)

-- check index explain ok
set enable_seqscan=off;
select /*+ indexscan(redis_opt_clsm_hash redis_opt_clsm_hash_pkey)*/ count(*) from redis_opt_clsm_hash where a > 5;
 count 
-------
    19
(1 row)

select /*+ indexscan(redis_opt_clsm_hash_part redis_opt_clsm_hash_part_pkey)*/ count(*) from redis_opt_clsm_hash_part where a > 5;
 count 
-------
    26
(1 row)

set enable_seqscan=on;
-- END RESIZE
-- STEP2 : simulate lsm offline expand
-- 1. Disable automatic compaction and perform compaction for residual buckets
SELECT gs_lsm_stop_autocompaction('write_group', 'dst_resize_group');
 gs_lsm_stop_autocompaction 
----------------------------
 t
(1 row)

-- 2. kvstore checkpoint
select gs_kvstore_checkpoint('write_group');
 gs_kvstore_checkpoint 
-----------------------
 t
(1 row)

-- 3. lock kvstore
SELECT * FROM pg_catalog.pgxc_parallel_query('all', 'call pg_lock_for_lsm_offline_dilatation()') AS (num bool);
INFO:  please do not close this session until you are done adding the new node
CONTEXT:  SQL statement "call pg_lock_for_lsm_offline_dilatation()"
 num 
-----
 t
 t
 t
 t
 t
 t
(6 rows)

-- 4 set guc
\! /ssd2/wx1485003/projects/build/regress/tmp_check/install//mppdb_temp_install/bin/gs_guc reload -Z coordinator -D /ssd2/wx1485003/projects/build/regress/tmp_check/coordinator1/ -c "lsm_offline_elastic=during" > /dev/null 2>&1
\! /ssd2/wx1485003/projects/build/regress/tmp_check/install//mppdb_temp_install/bin/gs_guc reload -Z coordinator -D /ssd2/wx1485003/projects/build/regress/tmp_check/coordinator2/ -c "lsm_offline_elastic=during" > /dev/null 2>&1
\! /ssd2/wx1485003/projects/build/regress/tmp_check/install//mppdb_temp_install/bin/gs_guc reload -Z datanode -D /ssd2/wx1485003/projects/build/regress/tmp_check/datanode1 -c "lsm_offline_elastic=during" >/dev/null 2>&1
\! /ssd2/wx1485003/projects/build/regress/tmp_check/install//mppdb_temp_install/bin/gs_guc reload -Z datanode -D /ssd2/wx1485003/projects/build/regress/tmp_check/datanode2 -c "lsm_offline_elastic=during" >/dev/null 2>&1
\! /ssd2/wx1485003/projects/build/regress/tmp_check/install//mppdb_temp_install/bin/gs_guc reload -Z datanode -D /ssd2/wx1485003/projects/build/regress/tmp_check/datanode3 -c "lsm_offline_elastic=during" >/dev/null 2>&1
\! /ssd2/wx1485003/projects/build/regress/tmp_check/install//mppdb_temp_install/bin/gs_guc reload -Z datanode -D /ssd2/wx1485003/projects/build/regress/tmp_check/datanode4 -c "lsm_offline_elastic=during" >/dev/null 2>&1
-- 5. kvstore checkpoint
SET distribute_test_param=0,CSTORE_LSM_KVSTORE_NO_LOCK,ERROR;
select gs_kvstore_checkpoint('write_group');
 gs_kvstore_checkpoint 
-----------------------
 t
(1 row)

-- 6. shutdown dest kvstore
select gs_shutdown_kvstore('dst_resize_group');
 gs_shutdown_kvstore 
---------------------
 t
(1 row)

-- 7. transfer meta info of kvstore
select gs_write_kvstore_meta_to_obs('write_group','dst_resize_group');
 gs_write_kvstore_meta_to_obs 
------------------------------
 t
(1 row)

select gs_get_kvstore_meta_from_obs('write_group','dst_resize_group');
 gs_get_kvstore_meta_from_obs 
------------------------------
 t
(1 row)

-- check start
RESET distribute_test_param;
select * from redis_opt_clsm_hash order by a;
 a  | b 
----+---
  1 | 1
  3 | 1
  4 | 1
  5 | 1
  6 | 1
  7 | 1
  8 | 1
  9 | 1
 10 | 1
 11 | 1
 12 | 1
 13 | 1
 14 | 1
 15 | 1
 16 | 1
 17 | 1
 18 | 1
 19 | 1
 20 | 1
 21 | 1
 22 | 1
 23 | 1
 24 | 1
(23 rows)

select /*+ indexscan(redis_opt_clsm_hash redis_opt_clsm_hash_pkey)*/ count(*) from redis_opt_clsm_hash where a > 5;
ERROR:  Cursor scan failed, error msg=Corruption: Bad table magic number: expected 9863518390377041911, found 0 in /ssd2/wx1485003/projects/build/regress/tmp_check/datanode1/pg_tblspc/2147483656/PG_9.2_201611171_datanode1/kvstore/856152201798926342/index/64246332.sst
SET distribute_test_param=0,CSTORE_LSM_KVSTORE_NO_LOCK,ERROR;
-- check end
-- 8. update VGROUPID
SET xc_maintenance_mode=on;
ALTER NODE GROUP "dst_resize_group" COPY VGROUPID FROM write_group;
SET xc_maintenance_mode=off;
-- 9.start dest kvstore
SELECT gs_startup_kvstore('dst_resize_group');
 gs_startup_kvstore 
--------------------
 t
(1 row)

-- 10. alter lsm table
call batch_modify_pgxcclass('write_group', 'dst_resize_group');
 batch_modify_pgxcclass 
------------------------
 
(1 row)

-- 11. clean lsn invalid info
select pgxc_clean_lsm_invalid_info('dst_resize_group');
 pgxc_clean_lsm_invalid_info 
-----------------------------
 t
(1 row)

-- check node_ids
select array_length(node_ids, 1) AS node_ids_num FROM pgxc_class where options = 'L';
 node_ids_num 
--------------
            3
            3
(2 rows)

-- check start
RESET distribute_test_param;
select * from redis_opt_clsm_hash order by a;
 a  | b 
----+---
  1 | 1
  3 | 1
  4 | 1
  5 | 1
  6 | 1
  7 | 1
  8 | 1
  9 | 1
 10 | 1
 11 | 1
 12 | 1
 13 | 1
 14 | 1
 15 | 1
 16 | 1
 17 | 1
 18 | 1
 19 | 1
 20 | 1
 21 | 1
 22 | 1
 23 | 1
 24 | 1
(23 rows)

select /*+ indexscan(redis_opt_clsm_hash redis_opt_clsm_hash_pkey)*/ count(*) from redis_opt_clsm_hash where a > 5;
ERROR:  Cursor scan failed, error msg=Corruption: Bad table magic number: expected 9863518390377041911, found 0 in /ssd2/wx1485003/projects/build/regress/tmp_check/datanode2/pg_tblspc/2147483656/PG_9.2_201611171_datanode2/kvstore/856152201798926343/index/64133434.sst
-- check end
-- 12. unlock kvstore
SELECT 1 FROM pg_catalog.pgxc_parallel_query('all', 'call pg_unlock_for_lsm_offline_dilatation()') AS (num bool);
 ?column? 
----------
        1
        1
        1
        1
        1
        1
(6 rows)

-- 13. set guc
\! /ssd2/wx1485003/projects/build/regress/tmp_check/install//mppdb_temp_install/bin/gs_guc reload -Z coordinator -D /ssd2/wx1485003/projects/build/regress/tmp_check/coordinator1/ -c "lsm_offline_elastic=on" > /dev/null 2>&1
\! /ssd2/wx1485003/projects/build/regress/tmp_check/install//mppdb_temp_install/bin/gs_guc reload -Z coordinator -D /ssd2/wx1485003/projects/build/regress/tmp_check/coordinator2/ -c "lsm_offline_elastic=on" > /dev/null 2>&1
\! /ssd2/wx1485003/projects/build/regress/tmp_check/install//mppdb_temp_install/bin/gs_guc reload -Z datanode -D /ssd2/wx1485003/projects/build/regress/tmp_check/datanode1 -c "lsm_offline_elastic=on" >/dev/null 2>&1
\! /ssd2/wx1485003/projects/build/regress/tmp_check/install//mppdb_temp_install/bin/gs_guc reload -Z datanode -D /ssd2/wx1485003/projects/build/regress/tmp_check/datanode2 -c "lsm_offline_elastic=on" >/dev/null 2>&1
\! /ssd2/wx1485003/projects/build/regress/tmp_check/install//mppdb_temp_install/bin/gs_guc reload -Z datanode -D /ssd2/wx1485003/projects/build/regress/tmp_check/datanode3 -c "lsm_offline_elastic=on" >/dev/null 2>&1
\! /ssd2/wx1485003/projects/build/regress/tmp_check/install//mppdb_temp_install/bin/gs_guc reload -Z datanode -D /ssd2/wx1485003/projects/build/regress/tmp_check/datanode4 -c "lsm_offline_elastic=on" >/dev/null 2>&1
-- 14. checkpoint and clean metadata(1:wait old transaction 2:close residual buckets 3:clean residual buckets rocksdb)
CHECKPOINT;
SELECT gs_clean_kvstore_meta('write_group','dst_resize_group');
 gs_clean_kvstore_meta 
-----------------------
 t
(1 row)

-- STEP 3: check data and index
vacuum redis_opt_clsm_hash;
vacuum redis_opt_clsm_hash_part;
-- check data 
select count(*) from redis_opt_clsm_hash;
 count 
-------
    23
(1 row)

execute direct on(datanode1) 'select * from redis_opt_clsm_hash order by a;';
 a  | b 
----+---
  3 | 1
  6 | 1
  8 | 1
 10 | 1
 11 | 1
 13 | 1
 14 | 1
 17 | 1
 19 | 1
 21 | 1
(10 rows)

execute direct on(datanode2) 'select * from redis_opt_clsm_hash order by a;';
 a  | b 
----+---
  1 | 1
  5 | 1
  7 | 1
 12 | 1
 15 | 1
 16 | 1
 22 | 1
 24 | 1
(8 rows)

execute direct on(datanode4) 'select * from redis_opt_clsm_hash order by a;';
 a  | b 
----+---
  4 | 1
  9 | 1
 18 | 1
 20 | 1
 23 | 1
(5 rows)

select count(*) from redis_opt_clsm_hash_part;
 count 
-------
    31
(1 row)

execute direct on(datanode1) 'select * from redis_opt_clsm_hash_part order by a;';
 a  | b  
----+----
  3 |  3
  6 |  6
  8 |  8
 10 | 10
 11 | 11
 13 | 13
 14 | 14
 51 | 51
 53 | 53
 54 | 54
 56 | 56
 57 | 57
 60 | 60
 63 | 63
 64 | 64
(15 rows)

execute direct on(datanode2) 'select * from redis_opt_clsm_hash_part order by a;';
 a  | b  
----+----
  0 |  0
  1 |  1
  5 |  5
  7 |  7
 12 | 12
 15 | 15
 52 | 52
 55 | 55
 59 | 59
 61 | 61
 65 | 65
(11 rows)

execute direct on(datanode4) 'select * from redis_opt_clsm_hash_part order by a;';
 a  | b  
----+----
  4 |  4
  9 |  9
 58 | 58
 62 | 62
 66 | 66
(5 rows)

-- check index explain ok
set enable_seqscan=off;
select /*+ indexscan(redis_opt_clsm_hash redis_opt_clsm_hash_pkey)*/ count(*) from redis_opt_clsm_hash where a > 5;
ERROR:  Cursor scan failed, error msg=Corruption: Bad table magic number: expected 9863518390377041911, found 0 in /ssd2/wx1485003/projects/build/regress/tmp_check/datanode2/pg_tblspc/2147483656/PG_9.2_201611171_datanode2/kvstore/856152201798926340/index/64242320.sst
select /*+ indexscan(redis_opt_clsm_hash_part redis_opt_clsm_hash_part_pkey)*/ count(*) from redis_opt_clsm_hash_part where a > 5;
ERROR:  Cursor scan failed, error msg=Corruption: Bad table magic number: expected 9863518390377041911, found 0 in /ssd2/wx1485003/projects/build/regress/tmp_check/datanode2/pg_tblspc/2147483656/PG_9.2_201611171_datanode2/kvstore/856152201798926349/index/64136331.sst
set enable_seqscan=on;
-- END RESIZE
-- check create/drop table and checkpoint ok
CREATE TABLE redis_opt_clsm_hash2 (a int primary key, b int) WITH (ORIENTATION = COLUMN, COLVERSION = 3.0, CLSM_MODE=ALL, enable_hstore_opt=on) DISTRIBUTE BY hash(a) TO GROUP write_group;
NOTICE:  CREATE TABLE / PRIMARY KEY will create implicit index "redis_opt_clsm_hash2_pkey" for table "redis_opt_clsm_hash2"
insert into redis_opt_clsm_hash2 values (generate_series(1, 24), 1);
ERROR:  Cursor scan failed, error msg=Corruption: Bad table magic number: expected 9863518390377041911, found 0 in /ssd2/wx1485003/projects/build/regress/tmp_check/datanode2/pg_tblspc/2147483656/PG_9.2_201611171_datanode2/kvstore/856152201798926346/index/64242568.sst
drop table redis_opt_clsm_hash2;
WARNING:  received unexpected EOF from datanode2[140168241500400]: Interrupted system call
WARNING:  Failed during commit prepared transaction: Failed to receive message from DataNode datanode2[140168241500400], error:Delete range failed after retries 3 times, dbid=856152201798926340, bucketid=4, start=0x800000078000070D, startLen=8, end=0x800000078000070E, endLen=8, error msg=OK
checkpoint;
ERROR:  pooler: failed to create 2 connections, Error Message: remote node datanode2, detail: could not connect to server: Operation now in progress
	Is the server running on host "localhost" (::1) and accepting
	TCP/IP connections on port 48678?, remote datanode datanode2
could not connect to server: Operation now i
