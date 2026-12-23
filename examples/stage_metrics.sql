-- Run from the repository root in DuckDB.
CREATE OR REPLACE TEMP VIEW benchmarks AS
FROM 'data/duckdb_benchmarks.parquet';

-- Context repeats on every timed sample. Keep one copy per stage.
CREATE OR REPLACE TEMP VIEW stages AS
FROM benchmarks WHERE sample_number = 1 AND included_in_analysis;

-- Compare each warm-up with the first timed call in that stage.
SELECT duckdb_version, threads, count(*) AS stages_with_warmups,
       median(warmup_wall_time_ms) AS warmup_ms,
       median(wall_time_ms) AS first_timed_ms,
       median(warmup_wall_time_ms / wall_time_ms) AS median_ratio
FROM stages
WHERE experiment = 'tpch_versions' AND query_id = 'tpch_q01'
  AND scale_factor = 100 AND warmup_wall_time_ms IS NOT NULL
GROUP BY ALL ORDER BY duckdb_version, threads;

-- Inspect coverage before interpreting RSS peaks or disk rates.
SELECT run_id, stage_id, to_timestamp(stage_start_epoch_s) AT TIME ZONE 'UTC' AS started_utc,
       rss_samples, sampled_peak_rss_bytes / 1e9 AS peak_rss_gb,
       disk_intervals, disk_covered_ms / 1000 AS covered_seconds,
       round(100 * disk_covered_ms / ((stage_end_epoch_s - stage_start_epoch_s) * 1000), 1) AS covered_pct,
       sampled_disk_read_bytes_per_s / 1e9 AS mean_read_gb_per_s,
       sampled_peak_disk_write_bytes_per_s / 1e9 AS peak_write_gb_per_s
FROM stages WHERE experiment = 'tpch_versions' AND scale_factor = 10000
ORDER BY stage_start_epoch_s LIMIT 20;

-- Inspect generation SQL and settings without executing the generator.
SELECT generation_sql_source, generation_sql, generation_parameters_json::JSON AS recipe,
       data_seed, schedule_seed, duckdb_settings_json::JSON AS settings, reference_sha256
FROM stages
WHERE experiment = 'synthetic_scaling' AND input_rows = 100000000
  AND query_id = 'group_customer' AND threads = 32 AND duckdb_version = '2.0.1'
ORDER BY execution_order LIMIT 1;
