-- Run from the repository root in DuckDB.
CREATE OR REPLACE TEMP VIEW benchmarks AS
FROM 'data/duckdb_benchmarks.parquet';

-- TPC-H Q1 scaling. The baseline is the median at 32 threads for the same build.
WITH timings AS (
    SELECT duckdb_version, threads, count(*) AS samples, median(wall_time_ms) AS ms,
           sum(cpu_time_ms) / sum(wall_time_ms) AS mean_cpus
    FROM benchmarks
    WHERE included_in_analysis AND experiment = 'tpch_versions'
      AND scale_factor = 100 AND query_id = 'tpch_q01'
    GROUP BY ALL
)
SELECT *, max(ms) FILTER (threads = 32) OVER (PARTITION BY duckdb_version) / ms AS speedup
FROM timings ORDER BY duckdb_version, threads;

-- Fastest tested thread count, breaking exact ties in favour of fewer threads.
WITH timings AS (
    SELECT duckdb_version, scale_factor, query_id, threads, median(wall_time_ms) AS ms
    FROM benchmarks
    WHERE included_in_analysis AND experiment = 'tpch_versions'
    GROUP BY ALL
)
SELECT * FROM timings
QUALIFY row_number() OVER (
    PARTITION BY duckdb_version, scale_factor, query_id ORDER BY ms, threads
) = 1
ORDER BY duckdb_version, scale_factor, query_id;
