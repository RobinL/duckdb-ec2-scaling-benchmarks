-- Model 1,000 back-to-back calls at the recorded launch estimate.
-- Inspect individual runs so that different launch rates stay separate.
SELECT instance_type, run_id, threads, hourly_cost_usd,
       median(wall_time_ms) AS ms,
       hourly_cost_usd * median(wall_time_ms) / 3600 AS usd_per_1000
FROM 'data/duckdb_benchmarks.parquet'
WHERE included_in_analysis AND experiment = 'field_guide'
  AND workload = 'size' AND query_id = 'group' AND input_rows = 100000000
  AND mode = 'standard' AND hourly_cost_usd IS NOT NULL
GROUP BY instance_type, run_id, threads, hourly_cost_usd ORDER BY usd_per_1000;
