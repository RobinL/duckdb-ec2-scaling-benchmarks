-- Run from the repository root in DuckDB.
CREATE OR REPLACE TEMP VIEW benchmarks AS
FROM 'data/duckdb_benchmarks.parquet';

-- Each profile here accompanies four benchmark samples.
SELECT duckdb_version, threads, profile_id, median(wall_time_ms) AS median_ms,
       profile_latency_ms, profile_peak_buffer_memory_bytes / 1e9 AS peak_gb,
       profile_peak_temp_dir_bytes / 1e9 AS temp_gb
FROM benchmarks
WHERE included_in_analysis AND experiment = 'synthetic_scaling'
  AND input_rows = 1600000000 AND query_id = 'group_customer'
GROUP BY ALL ORDER BY duckdb_version, threads;

-- One JSON document per profiled execution, across both profiling formats.
SELECT DISTINCT profile_id, explain_analyze_json::JSON AS profile
FROM benchmarks
WHERE experiment = 'synthetic_scaling' AND query_id = 'group_customer'
  AND threads = 192 AND input_rows = 100000000 AND explain_analyze_json IS NOT NULL
ORDER BY profile_id;
