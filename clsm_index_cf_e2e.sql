-- CLSM Index CF SQL benchmark.
--
-- The mutation mix follows patent_multiple_angles_bench.py A1:
--   32% point update, 49% point insert-if-unique, 19% point delete.
-- A separate point-get phase is included because it is the read path that the
-- hash index is meant to accelerate. Plan construction, ANALYZE, and checks
-- are outside the timed phases.

\set INDEX_PREFILL_ROWS 250000
\set INDEX_WORKLOAD_OPS 100000
\set INDEX_POINT_GET_OPS 100000

\timing off

DROP SCHEMA IF EXISTS clsm_index_cf_e2e CASCADE;
CREATE SCHEMA clsm_index_cf_e2e;
SET current_schema = clsm_index_cf_e2e;

SET enable_fast_query_shipping = off;
SET enable_indexscan = on;
SET enable_seqscan = off;
SET enable_bitmapscan = off;
SET enable_nestloop = on;
SET enable_hashjoin = off;
SET enable_mergejoin = off;

CREATE TABLE index_point_bench
(
    k varchar(74) PRIMARY KEY,
    v char(1) NOT NULL
)
WITH (
    ORIENTATION = COLUMN,
    COLVERSION = 3.0,
    CLSM_MODE = ALL,
    ENABLE_HSTORE_OPT = ON,
    ENABLE_DELTA = FALSE,
    DELTAROW_THRESHOLD = 100000000,
    MAX_BATCHROW = 10000
)
DISTRIBUTE BY HASH(k) TO GROUP write_group;

-- A large stable base makes point reads exercise flushed Index SSTs instead
-- of only the memtable. Fixed keys keep generation cost out of the workload.
INSERT INTO index_point_bench(k, v)
SELECT lpad(i::text, 74, '0'), 'v'
FROM generate_series(0, :INDEX_PREFILL_ROWS - 1) AS rows(i);
CHECKPOINT;
ANALYZE index_point_bench;

-- Keep operation keys disjoint. Updates move the primary key, which forces
-- the real index maintenance path (point delete + point put), instead of only
-- changing a non-indexed payload column.
CREATE TEMP TABLE index_update_plan
(
    old_k varchar(74) PRIMARY KEY,
    new_k varchar(74) UNIQUE,
    new_v char(1) NOT NULL
) ON COMMIT PRESERVE ROWS;

CREATE TEMP TABLE index_put_plan
(
    k varchar(74) PRIMARY KEY,
    v char(1) NOT NULL
) ON COMMIT PRESERVE ROWS;

CREATE TEMP TABLE index_delete_plan
(
    k varchar(74) PRIMARY KEY
) ON COMMIT PRESERVE ROWS;

CREATE TEMP TABLE index_get_plan
(
    k varchar(74) PRIMARY KEY
) ON COMMIT PRESERVE ROWS;

INSERT INTO index_update_plan(old_k, new_k, new_v)
SELECT lpad((:INDEX_POINT_GET_OPS + i - 1)::text, 74, '0'),
       lpad((:INDEX_PREFILL_ROWS + i - 1)::text, 74, '0'),
       'u'
FROM generate_series(1, :INDEX_WORKLOAD_OPS * 32 / 100) AS rows(i);

INSERT INTO index_put_plan(k, v)
SELECT lpad((:INDEX_PREFILL_ROWS + :INDEX_WORKLOAD_OPS * 32 / 100 + i - 1)::text,
            74, '0'),
       'p'
FROM generate_series(1, :INDEX_WORKLOAD_OPS * 49 / 100) AS rows(i);

INSERT INTO index_delete_plan(k)
SELECT lpad((:INDEX_POINT_GET_OPS +
             :INDEX_WORKLOAD_OPS * 32 / 100 + i - 1)::text, 74, '0')
FROM generate_series(1, :INDEX_WORKLOAD_OPS * 19 / 100) AS rows(i);

INSERT INTO index_get_plan(k)
SELECT lpad((i - 1)::text, 74, '0')
FROM generate_series(1, :INDEX_POINT_GET_OPS) AS rows(i);

ANALYZE index_update_plan;
ANALYZE index_put_plan;
ANALYZE index_delete_plan;
ANALYZE index_get_plan;

-- Confirm that a representative lookup and mutation use the primary index.
EXPLAIN (COSTS OFF)
SELECT /*+ indexscan(index_point_bench index_point_bench_pkey) */ b.v
FROM index_point_bench b
JOIN index_get_plan p ON p.k = b.k
WHERE p.k = lpad('123', 74, '0');

EXPLAIN (COSTS OFF)
UPDATE /*+ indexscan(index_point_bench index_point_bench_pkey) */
       index_point_bench b
SET k = p.new_k, v = p.new_v
FROM index_update_plan p
WHERE b.k = p.old_k;

-- Phase 0: direct point reads. The nested-loop join executes one primary-key
-- lookup per generated key while avoiding a client-side query loop.
\echo '=== PERF index.point_get: primary-key lookups ==='
\timing on
SELECT count(*) AS point_get_hits
FROM index_point_bench b
JOIN index_get_plan p ON p.k = b.k;
\timing off

-- Phase 1: A1 point updates. Updating the key exercises index delete/put.
\echo '=== PERF index.point_update: 32% of workload (key delete + put) ==='
\timing on
UPDATE /*+ indexscan(index_point_bench index_point_bench_pkey) */
       index_point_bench b
SET k = p.new_k, v = p.new_v
FROM index_update_plan p
WHERE b.k = p.old_k;
\timing off

-- Phase 2: A1 point inserts. All keys are absent, so uniqueness checks are
-- real point probes followed by Index CF puts.
\echo '=== PERF index.point_insert_unique: 49% of workload ==='
\timing on
INSERT INTO index_point_bench(k, v)
SELECT k, v FROM index_put_plan;
\timing off

-- Phase 3: A1 point deletes. Every key is an existing, untouched base key.
\echo '=== PERF index.point_delete: 19% of workload ==='
\timing on
DELETE /*+ indexscan(index_point_bench index_point_bench_pkey) */
FROM index_point_bench b
USING index_delete_plan p
WHERE b.k = p.k;
\timing off

-- Correctness checks are outside the benchmark interval.
\echo '=== RESULT index: row counts and Index CF physical stats ==='
SELECT count(*) AS final_rows FROM index_point_bench;
SELECT count(*) AS moved_updates
FROM index_point_bench
WHERE k >= lpad(:INDEX_PREFILL_ROWS::text, 74, '0');

SELECT bucket_id, cf_name, level, files
FROM gs_get_kvstore_db_comp_stats('write_group')
WHERE cf_name = 'index'
ORDER BY bucket_id, level;
\echo '=== END index performance report ==='
