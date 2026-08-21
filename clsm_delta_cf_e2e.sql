-- CLSM Delta CF write/full-merge end-to-end SQL benchmark.
--
-- Lifecycle model: tools/gdct_simulation_bench.cc
--   prepare a stable base relation (not timed)
--   insert Delta rows -> full merge -> update a random-looking row subset
--   -> full merge (all measured as separate SQL statements)
--
-- The defaults preserve the benchmark's 500 CUIDs, 60000 total rows/CUID,
-- 5000 changed rows/merge and two update/merge rounds.  Reduce them for a
-- smoke test.  No primary key or user index is created in this file.

\set DELTA_CUID_COUNT 500
\set DELTA_ROWS_PER_CUID 60000
\set DELTA_ROWS_PER_TIMED_INSERT 5000
\set DELTA_UPDATE_ROWS_PER_MERGE 5000

\timing off

DROP SCHEMA IF EXISTS clsm_delta_cf_e2e CASCADE;
CREATE SCHEMA clsm_delta_cf_e2e;
SET current_schema = clsm_delta_cf_e2e;

SET enable_fast_query_shipping = off;

CREATE TABLE delta_write_bench
(
    logical_cuid bigint NOT NULL,
    row_no integer NOT NULL,
    update_seq integer NOT NULL,
    payload varchar(200) NOT NULL,
    PARTIAL CLUSTER KEY(logical_cuid)
)
WITH (
    ORIENTATION = COLUMN,
    COLVERSION = 3.0,
    CLSM_MODE = ALL,
    ENABLE_HSTORE_OPT = ON,
    ENABLE_DELTA = FALSE,
    DELTAROW_THRESHOLD = 1000000,
    MAX_BATCHROW = 10000,
    PARTIAL_CLUSTER_ROWS = 60000
)
DISTRIBUTE BY HASH(logical_cuid) TO GROUP write_group;

CREATE OR REPLACE FUNCTION insert_cuid_ranges(
    p_first_cuid bigint,
    p_cuid_count bigint,
    p_first_row integer,
    p_rows_per_cuid integer,
    p_update_seq integer,
    p_measure boolean
)
RETURNS TABLE
(
    inserted_rows bigint,
    elapsed_ms numeric,
    rows_per_second numeric
)
AS $$
DECLARE
    cuid bigint;
    started_at timestamptz;
    finished_at timestamptz;
BEGIN
    IF p_cuid_count <= 0 OR p_rows_per_cuid <= 0 THEN
        RAISE EXCEPTION 'p_cuid_count and p_rows_per_cuid must be positive';
    END IF;

    inserted_rows := p_cuid_count * p_rows_per_cuid;
    IF p_measure THEN
        started_at := clock_timestamp();
    END IF;

    -- One INSERT per logical CUID follows gdct_simulation_bench's lifecycle:
    -- a CUID's row range is written together, while each batch remains below
    -- DELTAROW_THRESHOLD so it takes the Delta write path.
    FOR cuid IN p_first_cuid..(p_first_cuid + p_cuid_count - 1) LOOP
        INSERT INTO delta_write_bench
            (logical_cuid, row_no, update_seq, payload)
        SELECT cuid,
               row_id,
               p_update_seq,
               rpad(substr(md5(cuid::text || ':' || row_id::text || ':' ||
                                p_update_seq::text), 1, 32), 200, 'x')
        FROM generate_series(
                 p_first_row,
                 p_first_row + p_rows_per_cuid - 1
             ) AS rows(row_id);
    END LOOP;

    IF p_measure THEN
        finished_at := clock_timestamp();
        elapsed_ms := extract(epoch FROM (finished_at - started_at)) * 1000;
        rows_per_second :=
            CASE WHEN elapsed_ms > 0
                 THEN inserted_rows * 1000.0 / elapsed_ms
                 ELSE NULL
            END;
    ELSE
        elapsed_ms := NULL;
        rows_per_second := NULL;
    END IF;
    RETURN NEXT;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION update_random_cuid_rows(
    p_cuid_count bigint,
    p_rows_per_cuid integer,
    p_update_rows_per_cuid integer,
    p_update_seq integer
)
RETURNS TABLE
(
    updated_rows bigint,
    elapsed_ms numeric,
    rows_per_second numeric
)
AS $$
DECLARE
    started_at timestamptz;
    finished_at timestamptz;
BEGIN
    IF p_cuid_count <= 0 OR p_rows_per_cuid <= 0 OR
       p_update_rows_per_cuid <= 0 OR
       p_update_rows_per_cuid > p_rows_per_cuid THEN
        RAISE EXCEPTION 'invalid CUID/update row configuration';
    END IF;

    started_at := clock_timestamp();

    -- The modular mapping selects a stable, evenly distributed subset for
    -- every CUID without maintaining a user index.  With the default 60000-row
    -- keyspace, 2654435761 is coprime to the modulus, so exactly 5000 distinct
    -- rows/CUID are selected.  This models RandomUpdateRowsForRound().
    UPDATE delta_write_bench
       SET update_seq = p_update_seq,
           payload = rpad(substr(md5(logical_cuid::text || ':' ||
                                     row_no::text || ':' ||
                                     p_update_seq::text), 1, 32), 200, 'u')
     WHERE logical_cuid BETWEEN 1 AND p_cuid_count
       AND mod(
               row_no::bigint * 2654435761 +
               logical_cuid * 2246822519 +
               p_update_seq::bigint * 3266489917,
               p_rows_per_cuid
           ) < p_update_rows_per_cuid;

    GET DIAGNOSTICS updated_rows = ROW_COUNT;
    finished_at := clock_timestamp();
    elapsed_ms := extract(epoch FROM (finished_at - started_at)) * 1000;
    rows_per_second :=
        CASE WHEN elapsed_ms > 0
             THEN updated_rows * 1000.0 / elapsed_ms
             ELSE NULL
        END;
    RETURN NEXT;
END;
$$ LANGUAGE plpgsql;

-- Preparation is deliberately outside all timed intervals.  Leave the last
-- DELTA_ROWS_PER_TIMED_INSERT rows/CUID for the measured insert phase.
SELECT *
FROM insert_cuid_ranges(
    1,
    :DELTA_CUID_COUNT,
    0,
    :DELTA_ROWS_PER_CUID - :DELTA_ROWS_PER_TIMED_INSERT,
    1,
    false
);

SELECT hstore_full_merge('delta_write_bench');
CHECKPOINT;

SELECT count(*) AS prepared_rows FROM delta_write_bench;

-- Phase 1: measured Delta inserts.
\timing on
SELECT *
FROM insert_cuid_ranges(
    1,
    :DELTA_CUID_COUNT,
    :DELTA_ROWS_PER_CUID - :DELTA_ROWS_PER_TIMED_INSERT,
    :DELTA_ROWS_PER_TIMED_INSERT,
    1,
    true
);

-- Phase 2: measured insert full merge.
SELECT hstore_full_merge('delta_write_bench') AS insert_full_merge_rows;
\timing off

CHECKPOINT;
SELECT count(*) AS rows_after_insert_merge FROM delta_write_bench;

-- Phase 3..N: gdct_simulation_bench-style update/full-merge rounds.  SQL has
-- no loop meta-command, so the default two rounds are written explicitly.
-- Add/remove matching round blocks when testing a different round count.
\timing on
SELECT *
FROM update_random_cuid_rows(
    :DELTA_CUID_COUNT,
    :DELTA_ROWS_PER_CUID,
    :DELTA_UPDATE_ROWS_PER_MERGE,
    2
);
SELECT hstore_full_merge('delta_write_bench') AS update_round_1_full_merge_rows;

SELECT *
FROM update_random_cuid_rows(
    :DELTA_CUID_COUNT,
    :DELTA_ROWS_PER_CUID,
    :DELTA_UPDATE_ROWS_PER_MERGE,
    3
);
SELECT hstore_full_merge('delta_write_bench') AS update_round_2_full_merge_rows;
\timing off

-- Correctness and physical-state observations are outside measured intervals.
CHECKPOINT;

SELECT count(*) AS final_rows,
       count(DISTINCT logical_cuid) AS final_cuids,
       min(row_no) AS min_row_no,
       max(row_no) AS max_row_no,
       min(update_seq) AS min_update_seq,
       max(update_seq) AS max_update_seq
FROM delta_write_bench;

SELECT bucket_id, cf_name, level, files
FROM gs_get_kvstore_db_comp_stats('write_group')
WHERE cf_name IN ('delta', 'cudesc')
ORDER BY bucket_id, cf_name, level;
