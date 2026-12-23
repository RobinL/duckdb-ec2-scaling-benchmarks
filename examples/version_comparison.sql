-- Run from the repository root in DuckDB.
-- Compare identical input sizes and thread counts across two versions.
-- Each row is one synthetic query. A ratio above one favours 2.0.1.
WITH times AS (
    SELECT query_id, duckdb_version, median(wall_time_ms) AS ms
    FROM 'data/duckdb_benchmarks.parquet'
    WHERE included_in_analysis AND experiment = 'synthetic_scaling'
      AND input_rows = 1600000000 AND threads = 192
      AND duckdb_version IN ('1.5.6', '2.0.1')
    GROUP BY ALL
)
SELECT a.query_id, a.ms AS ms_156, b.ms AS ms_201, a.ms / b.ms AS speedup
FROM times a JOIN times b USING (query_id)
WHERE a.duckdb_version = '1.5.6' AND b.duckdb_version = '2.0.1'
ORDER BY speedup DESC;
