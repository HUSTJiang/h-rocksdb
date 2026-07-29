---------------------
-- TestCase Name  : clsm_dtype
-- TestCase No    :
-- TestCase Level : L1
-- TestCase Tag   : InDep
-- Description    : data type test for clsm index
-- Modified By    : z00644920, 2024/12/03
----------------------
CREATE SCHEMA clsm_index_dtype;
SET CURRENT_SCHEMA = clsm_index_dtype;
SET enable_seqscan = off;
set enable_indexscan = on;
-- 1. varchar with collation en_US.utf8
DROP TABLE IF EXISTS test_utf8;
NOTICE:  table "test_utf8" does not exist, skipping
CREATE TABLE test_utf8(
c1 int,
c2 bigint,
c3 varchar COLLATE "en_US.utf8",
c4 timestamp,
c5 decimal(20,6),
c6 char(32),
c7 float,
PRIMARY KEY(c1,c3,c2))
WITH (ORIENTATION=COLUMN, ENABLE_DELTA=FALSE, CLSM_MODE=all, COLVERSION=3.0) distribute by hash(c1,c3) TO GROUP write_group;
NOTICE:  CREATE TABLE / PRIMARY KEY will create implicit index "test_utf8_pkey" for table "test_utf8"
INSERT INTO test_utf8 VALUES(1992,86242831871407,'pur1992','2022-4-26 15:30:00',0.096801,'jks',0.156542);
INSERT INTO test_utf8 VALUES(1996,86242831871411,'c%qAfduA*1996','2022-4-26 15:30:00',0.096801,'jks',0.156542);
INSERT INTO test_utf8 VALUES(1998,86242831871413,'zv1998','2022-4-26 15:30:00',0.096801,'jks',0.156542);
INSERT INTO test_utf8 VALUES(2000,86242831871415,'%Jrydwu2000','2022-4-26 15:30:00',0.096801,'jks',0.156542);
SELECT /*+ indexscan(test_utf8 test_utf8_pkey)*/ * FROM test_utf8 WHERE c3 > 'c' ORDER BY c3;
  c1  |       c2       |      c3       |            c4            |   c5    |                c6                |   c7    
------+----------------+---------------+--------------------------+---------+----------------------------------+---------
 1996 | 86242831871411 | c%qAfduA*1996 | Tue Apr 26 15:30:00 2022 | .096801 | jks                              | .156542
 2000 | 86242831871415 | %Jrydwu2000   | Tue Apr 26 15:30:00 2022 | .096801 | jks                              | .156542
 1992 | 86242831871407 | pur1992       | Tue Apr 26 15:30:00 2022 | .096801 | jks                              | .156542
 1998 | 86242831871413 | zv1998        | Tue Apr 26 15:30:00 2022 | .096801 | jks                              | .156542
(4 rows)

-- 2. varchar with collation C
DROP TABLE IF EXISTS test_c;
NOTICE:  table "test_c" does not exist, skipping
CREATE TABLE test_c(
c1 int,
c2 bigint,
c3 varchar COLLATE "C",
c4 timestamp,
c5 decimal(20,6),
c6 char(32),
c7 float,
PRIMARY KEY(c1,c3,c2))
WITH (ORIENTATION=COLUMN, ENABLE_DELTA=FALSE, CLSM_MODE=all, COLVERSION=3.0) distribute by hash(c1,c3) TO GROUP write_group;
NOTICE:  CREATE TABLE / PRIMARY KEY will create implicit index "test_c_pkey" for table "test_c"
INSERT INTO test_c VALUES(1992,86242831871407,'pur1992','2022-4-26 15:30:00',0.096801,'jks',0.156542);
INSERT INTO test_c VALUES(1996,86242831871411,'c%qAfduA*1996','2022-4-26 15:30:00',0.096801,'jks',0.156542);
INSERT INTO test_c VALUES(1998,86242831871413,'zv1998','2022-4-26 15:30:00',0.096801,'jks',0.156542);
INSERT INTO test_c VALUES(2000,86242831871415,'%Jrydwu2000','2022-4-26 15:30:00',0.096801,'jks',0.156542);
SELECT /*+ indexscan(test_c test_c_pkey)*/ * FROM test_c WHERE c3 > 'c' ORDER BY c3;
  c1  |       c2       |      c3       |            c4            |   c5    |                c6                |   c7    
------+----------------+---------------+--------------------------+---------+----------------------------------+---------
 1996 | 86242831871411 | c%qAfduA*1996 | Tue Apr 26 15:30:00 2022 | .096801 | jks                              | .156542
 1992 | 86242831871407 | pur1992       | Tue Apr 26 15:30:00 2022 | .096801 | jks                              | .156542
 1998 | 86242831871413 | zv1998        | Tue Apr 26 15:30:00 2022 | .096801 | jks                              | .156542
(3 rows)

-- 3. varchar with de_DE and range scan(compare with NULL)
DROP TABLE IF EXISTS test_de;
NOTICE:  table "test_de" does not exist, skipping
create table test_de(a text primary key collate "de_DE", b int)
WITH (ORIENTATION=COLUMN, ENABLE_HSTORE_OPT=TRUE, ENABLE_DELTA=FALSE, CLSM_MODE=all, COLVERSION=3.0)DISTRIBUTE BY HASH(a);
NOTICE:  CREATE TABLE / PRIMARY KEY will create implicit index "test_de_pkey" for table "test_de"
insert into test_de values('olympusis50', 1);
insert into test_de values('olympus is50', 2);
SELECT /*+ indexscan(test_de collatetest_pkey)*/ * FROM test_de where a > 'a' ORDER BY 1;
      a       | b 
--------------+---
 olympusis50  | 1
 olympus is50 | 2
(2 rows)

SELECT /*+ indexscan(test_de collatetest_pkey)*/ * FROM test_de where a <= 'a' ORDER BY 1;
 a | b 
---+---
(0 rows)

SELECT /*+ indexscan(test_de collatetest_pkey)*/ * FROM test_de where a IS NULL;
 a | b 
---+---
(0 rows)

SELECT /*+ indexscan(test_de collatetest_pkey)*/ * FROM test_de where a IS NOT NULL ORDER BY 1;
      a       | b 
--------------+---
 olympusis50  | 1
 olympus is50 | 2
(2 rows)

-- 4.1 bpchar with collation en_US.utf8, disable hstore_opt
DROP TABLE IF EXISTS test_bpchar_utf8;
NOTICE:  table "test_bpchar_utf8" does not exist, skipping
CREATE TABLE test_bpchar_utf8(
c1 int,
c2 bigint,
c3 char(50) COLLATE "en_US.utf8",
c4 timestamp,
c5 decimal(20,6),
c6 char(32),
c7 float,
PRIMARY KEY(c1,c3,c2))
WITH (ORIENTATION=COLUMN, ENABLE_DELTA=FALSE, CLSM_MODE=all, ENABLE_HSTORE_OPT=true, COLVERSION=3.0) distribute by hash(c1,c3) TO GROUP write_group;
NOTICE:  CREATE TABLE / PRIMARY KEY will create implicit index "test_bpchar_utf8_pkey" for table "test_bpchar_utf8"
INSERT INTO test_bpchar_utf8 VALUES(1992,86242831871407,'pur1992','2022-4-26 15:30:00',0.096801,'jks',0.156542);
INSERT INTO test_bpchar_utf8 VALUES(1996,86242831871411,'c%qAfduA*1996','2022-4-26 15:30:00',0.096801,'jks',0.156542);
INSERT INTO test_bpchar_utf8 VALUES(1998,86242831871413,'zv1998','2022-4-26 15:30:00',0.096801,'jks',0.156542);
INSERT INTO test_bpchar_utf8 VALUES(2000,86242831871415,'%Jrydwu2000','2022-4-26 15:30:00',0.096801,'jks',0.156542);
SELECT * FROM test_bpchar_utf8 WHERE c3 > 'c' ORDER BY c3;
  c1  |       c2       |                         c3                         |            c4            |   c5    |                c6                |   c7    
------+----------------+----------------------------------------------------+--------------------------+---------+----------------------------------+---------
 1996 | 86242831871411 | c%qAfduA*1996                                      | Tue Apr 26 15:30:00 2022 | .096801 | jks                              | .156542
 2000 | 86242831871415 | %Jrydwu2000                                        | Tue Apr 26 15:30:00 2022 | .096801 | jks                              | .156542
 1992 | 86242831871407 | pur1992                                            | Tue Apr 26 15:30:00 2022 | .096801 | jks                              | .156542
 1998 | 86242831871413 | zv1998                                             | Tue Apr 26 15:30:00 2022 | .096801 | jks                              | .156542
(4 rows)

-- 4.2 bpchar with collation en_US.utf8, enable hstore_opt
DROP TABLE IF EXISTS test_bpchar_utf8_hstore;
NOTICE:  table "test_bpchar_utf8_hstore" does not exist, skipping
CREATE TABLE test_bpchar_utf8_hstore(
c1 int,
c2 bigint,
c3 char(50) COLLATE "en_US.utf8",
c4 timestamp,
c5 decimal(20,6),
c6 char(32),
c7 float,
PRIMARY KEY(c1,c3,c2))
WITH (ORIENTATION=COLUMN, ENABLE_DELTA=FALSE, CLSM_MODE=all, ENABLE_HSTORE_OPT=true, COLVERSION=3.0) distribute by hash(c1,c3) TO GROUP write_group;
NOTICE:  CREATE TABLE / PRIMARY KEY will create implicit index "test_bpchar_utf8_hstore_pkey" for table "test_bpchar_utf8_hstore"
INSERT INTO test_bpchar_utf8_hstore VALUES(1992,86242831871407,'pur1992','2022-4-26 15:30:00',0.096801,'jks',0.156542);
INSERT INTO test_bpchar_utf8_hstore VALUES(1996,86242831871411,'c%qAfduA*1996','2022-4-26 15:30:00',0.096801,'jks',0.156542);
INSERT INTO test_bpchar_utf8_hstore VALUES(1998,86242831871413,'zv1998','2022-4-26 15:30:00',0.096801,'jks',0.156542);
INSERT INTO test_bpchar_utf8_hstore VALUES(2000,86242831871415,'%Jrydwu2000','2022-4-26 15:30:00',0.096801,'jks',0.156542);
SELECT * FROM test_bpchar_utf8_hstore WHERE c3 > 'c' ORDER BY c3;
  c1  |       c2       |                         c3                         |            c4            |   c5    |                c6                |   c7    
------+----------------+----------------------------------------------------+--------------------------+---------+----------------------------------+---------
 1996 | 86242831871411 | c%qAfduA*1996                                      | Tue Apr 26 15:30:00 2022 | .096801 | jks                              | .156542
 2000 | 86242831871415 | %Jrydwu2000                                        | Tue Apr 26 15:30:00 2022 | .096801 | jks                              | .156542
 1992 | 86242831871407 | pur1992                                            | Tue Apr 26 15:30:00 2022 | .096801 | jks                              | .156542
 1998 | 86242831871413 | zv1998                                             | Tue Apr 26 15:30:00 2022 | .096801 | jks                              | .156542
(4 rows)

-- 5.1 test bpchar with collation C, disable hstore_opt
DROP TABLE IF EXISTS test_bpchar_c;
NOTICE:  table "test_bpchar_c" does not exist, skipping
CREATE TABLE test_bpchar_c(
c1 int,
c2 bigint,
c3 char(50) COLLATE "C",
c4 timestamp,
c5 decimal(20,6),
c6 char(32),
c7 float,
PRIMARY KEY(c1,c3,c2))
WITH (ORIENTATION=COLUMN, ENABLE_DELTA=FALSE, CLSM_MODE=all, ENABLE_HSTORE_OPT=true, COLVERSION=3.0) distribute by hash(c1,c3) TO GROUP write_group;
NOTICE:  CREATE TABLE / PRIMARY KEY will create implicit index "test_bpchar_c_pkey" for table "test_bpchar_c"
INSERT INTO test_bpchar_c VALUES(1992,86242831871407,'pur1992','2022-4-26 15:30:00',0.096801,'jks',0.156542);
INSERT INTO test_bpchar_c VALUES(1996,86242831871411,'c%qAfduA*1996','2022-4-26 15:30:00',0.096801,'jks',0.156542);
INSERT INTO test_bpchar_c VALUES(1998,86242831871413,'zv1998','2022-4-26 15:30:00',0.096801,'jks',0.156542);
INSERT INTO test_bpchar_c VALUES(2000,86242831871415,'%Jrydwu2000','2022-4-26 15:30:00',0.096801,'jks',0.156542);
SELECT * FROM test_bpchar_c WHERE c3 > 'c' ORDER BY c3;
  c1  |       c2       |                         c3                         |            c4            |   c5    |                c6                |   c7    
------+----------------+----------------------------------------------------+--------------------------+---------+----------------------------------+---------
 1996 | 86242831871411 | c%qAfduA*1996                                      | Tue Apr 26 15:30:00 2022 | .096801 | jks                              | .156542
 1992 | 86242831871407 | pur1992                                            | Tue Apr 26 15:30:00 2022 | .096801 | jks                              | .156542
 1998 | 86242831871413 | zv1998                                             | Tue Apr 26 15:30:00 2022 | .096801 | jks                              | .156542
(3 rows)

-- 5.2 test bpchar with collation C, enable hstore_opt
DROP TABLE IF EXISTS test_bpchar_c_hstore;
NOTICE:  table "test_bpchar_c_hstore" does not exist, skipping
CREATE TABLE test_bpchar_c_hstore(
c1 int,
c2 bigint,
c3 char(50) COLLATE "C",
c4 timestamp,
c5 decimal(20,6),
c6 char(32),
c7 float,
PRIMARY KEY(c1,c3,c2))
WITH (ORIENTATION=COLUMN, ENABLE_DELTA=FALSE, CLSM_MODE=all, ENABLE_HSTORE_OPT=true, COLVERSION=3.0) distribute by hash(c1,c3) TO GROUP write_group;
NOTICE:  CREATE TABLE / PRIMARY KEY will create implicit index "test_bpchar_c_hstore_pkey" for table "test_bpchar_c_hstore"
INSERT INTO test_bpchar_c_hstore VALUES(1992,86242831871407,'pur1992','2022-4-26 15:30:00',0.096801,'jks',0.156542);
INSERT INTO test_bpchar_c_hstore VALUES(1996,86242831871411,'c%qAfduA*1996','2022-4-26 15:30:00',0.096801,'jks',0.156542);
INSERT INTO test_bpchar_c_hstore VALUES(1998,86242831871413,'zv1998','2022-4-26 15:30:00',0.096801,'jks',0.156542);
INSERT INTO test_bpchar_c_hstore VALUES(2000,86242831871415,'%Jrydwu2000','2022-4-26 15:30:00',0.096801,'jks',0.156542);
SELECT * FROM test_bpchar_c_hstore WHERE c3 > 'c' ORDER BY c3;
  c1  |       c2       |                         c3                         |            c4            |   c5    |                c6                |   c7    
------+----------------+----------------------------------------------------+--------------------------+---------+----------------------------------+---------
 1996 | 86242831871411 | c%qAfduA*1996                                      | Tue Apr 26 15:30:00 2022 | .096801 | jks                              | .156542
 1992 | 86242831871407 | pur1992                                            | Tue Apr 26 15:30:00 2022 | .096801 | jks                              | .156542
 1998 | 86242831871413 | zv1998                                             | Tue Apr 26 15:30:00 2022 | .096801 | jks                              | .156542
(3 rows)

-- compare bpchar with different length
SELECT * FROM test_bpchar_c WHERE c3 > 'zv1998'::char(49) ORDER BY c3;
 c1 | c2 | c3 | c4 | c5 | c6 | c7 
----+----+----+----+----+----+----
(0 rows)

SELECT * FROM test_bpchar_c WHERE c3 < 'zv1998'::char(51) ORDER BY c3;
  c1  |       c2       |                         c3                         |            c4            |   c5    |                c6                |   c7    
------+----------------+----------------------------------------------------+--------------------------+---------+----------------------------------+---------
 2000 | 86242831871415 | %Jrydwu2000                                        | Tue Apr 26 15:30:00 2022 | .096801 | jks                              | .156542
 1996 | 86242831871411 | c%qAfduA*1996                                      | Tue Apr 26 15:30:00 2022 | .096801 | jks                              | .156542
 1992 | 86242831871407 | pur1992                                            | Tue Apr 26 15:30:00 2022 | .096801 | jks                              | .156542
(3 rows)

-- clean
DROP TABLE IF EXISTS test_utf8;
DROP TABLE IF EXISTS test_c;
DROP TABLE IF EXISTS test_de;
DROP TABLE IF EXISTS test_bpchar_utf8;
DROP TABLE IF EXISTS test_bpchar_utf8_hstore;
DROP TABLE IF EXISTS test_bpchar_c;
DROP TABLE IF EXISTS test_bpchar_c_hstore;
SET enable_seqscan = on;
set enable_indexscan = off;
DROP SCHEMA clsm_index_dtype cascade;
-- database with different collate
CREATE DATABASE korean WITH ENCODING 'EUC_KR' LC_COLLATE='ko_KR.euckr' LC_CTYPE='ko_KR.euckr' TEMPLATE=template0;
\c korean
create table test(a int, b text, c int, PRIMARY KEY(a, b))
WITH (ORIENTATION=COLUMN, ENABLE_HSTORE_OPT=TRUE, ENABLE_DELTA=FALSE, CLSM_MODE=all, COLVERSION=3.0)DISTRIBUTE BY HASH(a);
NOTICE:  CREATE TABLE / PRIMARY KEY will create implicit index "test_pkey" for table "test"
insert into test values(1, 'olympusis50', 1);
ERROR:  Cursor scan failed, error msg=Corruption: Bad table magic number: expected 9863518390377041911, found 0 in /ssd2/wx1485003/projects/build/regress/tmp_check/datanode1/pg_tblspc/2147483656/PG_9.2_201611171_datanode1/kvstore/856152201798926346/index/63764603.sst
insert into test values(1, 'olympus is50', 2);
ERROR:  Cursor scan failed, error msg=Corruption: Bad table magic number: expected 9863518390377041911, found 0 in /ssd2/wx1485003/projects/build/regress/tmp_check/datanode1/pg_tblspc/2147483656/PG_9.2_201611171_datanode1/kvstore/856152201798926346/index/63764603.sst
checkpoint;
\c regression