-- CLSM Index CF end-to-end SQL benchmark.
--
-- Workload model: tools/patent_multiple_angles_bench.py A1
--   prepare: random unique prefill (not timed)
--   workload: 32% point Insert, 49% point Get, 19% point Delete (timed)
--
-- Run this file in an otherwise idle test database.  The CF statistics are
-- database/node-group scoped, so unrelated CLSM writes make them ambiguous.

-- SQL executor/transaction overhead is much higher than direct db_bench.
-- These defaults target an end-to-end runtime below five minutes.  A larger
-- on-disk prefill raises the chance of Index SST reads, while the smaller
-- measured operation count keeps SQL executor overhead bounded.
\set INDEX_PREFILL_ROWS 100000
\set INDEX_WORKLOAD_OPS 10000
\set INDEX_MAX_SECONDS 180
\set INDEX_RANDOM_SEED 0.20260820

\timing off

DROP SCHEMA IF EXISTS clsm_index_cf_e2e CASCADE;
CREATE SCHEMA clsm_index_cf_e2e;
SET current_schema = clsm_index_cf_e2e;

SET enable_fast_query_shipping = off;
SET enable_indexscan = on;
SET enable_seqscan = off;
SET enable_bitmapscan = off;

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

-- A1-style unique prefill is outside the measured interval.  Do not sort this
-- input randomly: Index CF hash routing already disperses the physical keys,
-- and a 100000-row SQL sort would only add preparation overhead.
INSERT INTO index_point_bench(k, v)
SELECT lpad(i::text, 74, '0'), 'v'
FROM generate_series(0, :INDEX_PREFILL_ROWS - 1) AS g(i);

-- Do not call hstore_full_merge() in this benchmark.  It may scan a key range
-- while finding Delta rows.  DELTAROW_THRESHOLD is deliberately above the
-- whole workload size; also stop the HStore auto-merge worker in the test
-- environment when a strict no-full-merge run is required.
--
-- CHECKPOINT is outside the measured interval and is intentional: the base
-- Index CF must be flushed to SST before point reads can perform real file I/O.
CHECKPOINT;
ANALYZE index_point_bench;

-- Precompute every operation, key and value outside the measured interval.
-- The pools are disjoint:
--   Put    -> new unique keys above the prefill range
--   Get    -> immutable existing keys in the lower prefill range
--   Delete -> unique existing keys reserved at the end of the prefill range
-- This prevents Get from being satisfied by transaction-local Put/Delete
-- entries and removes random(), lpad() and md5() from the timed loop.
CREATE TEMP TABLE index_point_plan
(
    seq bigint NOT NULL,
    op_code char(1) NOT NULL,
    k varchar(74) NOT NULL,
    v char(1)
) ON COMMIT PRESERVE ROWS;

SELECT setseed(:INDEX_RANDOM_SEED);
INSERT INTO index_point_plan(seq, op_code, k, v)
WITH operations AS
(
    SELECT 'P'::char(1) AS op_code,
           lpad((:INDEX_PREFILL_ROWS + i - 1)::text, 74, '0') AS k,
           'v'::char(1) AS v
    FROM generate_series(1, :INDEX_WORKLOAD_OPS * 32 / 100) AS puts(i)

    UNION ALL

    SELECT 'G'::char(1),
           lpad(mod(
                    i::bigint * 2654435761 + 214013,
                    :INDEX_PREFILL_ROWS -
                    (:INDEX_WORKLOAD_OPS -
                     :INDEX_WORKLOAD_OPS * 32 / 100 -
                     :INDEX_WORKLOAD_OPS * 49 / 100)
                )::text, 74, '0'),
           NULL::char(1)
    FROM generate_series(1, :INDEX_WORKLOAD_OPS * 49 / 100) AS gets(i)

    UNION ALL

    SELECT 'D'::char(1),
           lpad((
                    :INDEX_PREFILL_ROWS -
                    (:INDEX_WORKLOAD_OPS -
                     :INDEX_WORKLOAD_OPS * 32 / 100 -
                     :INDEX_WORKLOAD_OPS * 49 / 100) + i - 1
                )::text, 74, '0'),
           NULL::char(1)
    FROM generate_series(
             1,
             :INDEX_WORKLOAD_OPS -
             :INDEX_WORKLOAD_OPS * 32 / 100 -
             :INDEX_WORKLOAD_OPS * 49 / 100
         ) AS deletes(i)
)
SELECT row_number() OVER (ORDER BY random()), op_code, k, v
FROM operations;

-- Verify once, outside the timed interval, that the SQL uses the primary-key
-- index.  Do not use EXPLAIN ANALYZE in the measured workload.
EXPLAIN (COSTS OFF)
SELECT /*+ indexscan(index_point_bench index_point_bench_pkey) */ 1
FROM index_point_bench
WHERE k = lpad((:INDEX_PREFILL_ROWS / 2)::text, 74, '0');

EXPLAIN (COSTS OFF)
DELETE /*+ indexscan(index_point_bench index_point_bench_pkey) */
FROM index_point_bench
WHERE k = lpad((:INDEX_PREFILL_ROWS - 1)::text, 74, '0');

CREATE OR REPLACE FUNCTION run_index_point_io(p_max_seconds integer)
RETURNS TABLE
(
    operations bigint,
    put_operations bigint,
    get_operations bigint,
    get_found bigint,
    delete_operations bigint,
    delete_applied bigint,
    elapsed_ms numeric,
    operations_per_second numeric
)
AS $$
DECLARE
    i integer;
    plan_operations text[];
    plan_keys text[];
    plan_values text[];
    plan_size integer;
    key_text varchar(74);
    value_text char(1);
    started_at timestamptz;
    finished_at timestamptz;
BEGIN
    IF p_max_seconds <= 0 THEN
        RAISE EXCEPTION 'p_max_seconds must be positive';
    END IF;

    -- Materialize the small, sequential plan before starting the server-side
    -- timer.  The gsql statement timer still includes this one-time load.
    SELECT array_agg(op_code ORDER BY seq),
           array_agg(k ORDER BY seq),
           array_agg(v ORDER BY seq)
      INTO plan_operations, plan_keys, plan_values
      FROM index_point_plan;
    plan_size := coalesce(array_length(plan_operations, 1), 0);
    IF plan_size = 0 THEN
        RAISE EXCEPTION 'index_point_plan is empty';
    END IF;

    operations := 0;
    put_operations := 0;
    get_operations := 0;
    get_found := 0;
    delete_operations := 0;
    delete_applied := 0;

    started_at := clock_timestamp();

    FOR i IN 1..plan_size LOOP
        -- Check in batches so clock reads do not dominate point operations.
        -- At most 99 additional operations execute after the time budget.
        IF mod(i, 100) = 0 AND
           extract(epoch FROM (clock_timestamp() - started_at)) >=
               p_max_seconds THEN
            EXIT;
        END IF;

        key_text := plan_keys[i];

        IF plan_operations[i] = 'P' THEN
            -- The key is pre-generated and absent, so this is one point
            -- uniqueness probe followed by one Index CF point write.
            value_text := plan_values[i];
            INSERT INTO index_point_bench(k, v) VALUES (key_text, value_text);
            put_operations := put_operations + 1;

        ELSIF plan_operations[i] = 'G' THEN
            -- Immutable random hit: it cannot be served by a write made in
            -- this timed transaction.
            PERFORM 1 FROM index_point_bench WHERE k = key_text;
            get_operations := get_operations + 1;
            IF FOUND THEN
                get_found := get_found + 1;
            END IF;

        ELSE
            -- Every Delete key is a distinct existing primary key.  A separate
            -- existence query would only duplicate SQL executor/index work.
            DELETE FROM index_point_bench WHERE k = key_text;
            delete_operations := delete_operations + 1;
            IF FOUND THEN
                delete_applied := delete_applied + 1;
            END IF;
        END IF;
        operations := operations + 1;
    END LOOP;

    finished_at := clock_timestamp();
    elapsed_ms := extract(epoch FROM (finished_at - started_at)) * 1000;
    operations_per_second :=
        CASE WHEN elapsed_ms > 0
             THEN operations * 1000.0 / elapsed_ms
             ELSE NULL
        END;
    RETURN NEXT;
END;
$$ LANGUAGE plpgsql;

-- Only this SELECT is the measured A1-ratio Index workload.  gsql reports
-- client-observed statement time; the returned elapsed_ms reports the server
-- point-operation interval without plan generation/materialization.
\timing on
SELECT *
FROM run_index_point_io(:INDEX_MAX_SECONDS);
\timing off

-- Post-workload validation and physical-state observations are not timed.
SELECT count(*) AS final_rows FROM index_point_bench;

SELECT bucket_id, cf_name, level, files
FROM gs_get_kvstore_db_comp_stats('write_group')
WHERE cf_name = 'index'
ORDER BY bucket_id, level;
