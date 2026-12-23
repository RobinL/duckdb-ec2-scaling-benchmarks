-- Run from the repository root in DuckDB.
CREATE OR REPLACE TEMP VIEW benchmarks AS
FROM 'data/duckdb_benchmarks.parquet';

-- Whole-window rates, including the time to finish the last queries.
SELECT query_id, processes, threads, numa_policy, sum(queries_completed) AS completions,
       sum(queries_completed) * 1000 / sum(wall_time_ms) AS pooled_batch_qps
FROM benchmarks
WHERE included_in_analysis AND measurement_type = 'throughput_window'
GROUP BY ALL ORDER BY query_id, processes, threads, numa_policy;
