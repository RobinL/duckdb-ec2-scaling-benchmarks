-- Each row of this view combines four timed calls and one separate diagnostic.
-- Keep zero-spill controls. Both media use the same local input database.
CREATE OR REPLACE TEMP VIEW spill_cases AS
SELECT run_id, instance_type, input_rows, query_id, threads, memory_limit, mode,
       profile_id, count(*) AS timed_calls, median(wall_time_ms) / 1000 AS median_s,
       max(json_extract_string(explain_analyze_json,
                               '$.system.total_bytes_spilled')::BIGINT) AS spilled_bytes,
       max(profile_peak_temp_dir_bytes) AS peak_temp_bytes
FROM 'data/duckdb_benchmarks.parquet'
WHERE experiment = 'spill' AND included_in_analysis
GROUP BY ALL;

-- How often did the separate diagnostic report a spill?
SELECT mode, query_id, count(*) AS profiles,
       countif(spilled_bytes > 0) AS profiles_with_spill
FROM spill_cases
GROUP BY ALL
ORDER BY mode, query_id;

-- Match temporary storage on the same host, input, query and thread count.
-- A ratio above 1 means the median was longer with the gp3 temporary directory.
SELECT n.instance_type, n.input_rows, n.query_id, n.threads, n.memory_limit,
       round(n.median_s, 2) AS nvme_s, round(g.median_s, 2) AS gp3_s,
       round(g.median_s / n.median_s, 2) AS gp3_over_nvme,
       round(n.spilled_bytes / 1e9, 2) AS nvme_spill_gb,
       round(g.spilled_bytes / 1e9, 2) AS gp3_spill_gb
FROM spill_cases n JOIN spill_cases g
  USING (run_id, instance_type, input_rows, query_id, threads, memory_limit)
WHERE n.mode = 'nvme' AND g.mode = 'gp3'
ORDER BY gp3_over_nvme DESC, n.instance_type, n.input_rows, n.query_id;

-- Hold host and input fixed to compare half and all logical CPUs.
SELECT instance_type, input_rows, threads, memory_limit, timed_calls,
       round(median_s, 2) AS median_seconds,
       round(spilled_bytes / 1e9, 2) AS cumulative_spill_gb,
       round(peak_temp_bytes / 1e9, 2) AS peak_temp_gb
FROM spill_cases
WHERE mode = 'nvme' AND query_id = 'group_wide'
ORDER BY instance_type, input_rows, threads;

-- Inspect each timed process I/O delta separately from the diagnostic.
SELECT mode, pass_number, sample_number, round(wall_time_ms / 1000, 2) AS seconds,
       json_extract_string(extra_metrics, '$.io.read_bytes')::BIGINT AS process_read_bytes,
       json_extract_string(extra_metrics, '$.io.write_bytes')::BIGINT AS process_write_bytes
FROM 'data/duckdb_benchmarks.parquet'
WHERE experiment = 'spill' AND included_in_analysis
  AND instance_type = 'c8id.xlarge' AND input_rows = 200000000
  AND query_id = 'group_wide' AND threads = 4
ORDER BY mode, pass_number, sample_number;
