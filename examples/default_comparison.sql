-- One median per host and query. A separate profile accompanies all four calls.
CREATE OR REPLACE TEMP VIEW matched_64 AS
SELECT workload, query_id, instance_type, physical_cores, profile_id,
       count(*) AS samples, median(wall_time_ms) AS median_ms,
       sum(cpu_time_ms) / sum(wall_time_ms) AS avg_cpus,
       max(json_extract_string(explain_analyze_json,
               '$.system.total_bytes_spilled')::BIGINT) AS spilled_bytes,
       max(json_extract_string(extra_metrics,
               '$.cost_per_1000_usd.on_demand')::DOUBLE) AS on_demand_usd,
       max(json_extract_string(extra_metrics,
               '$.cost_per_1000_usd.spot')::DOUBLE) AS spot_usd
FROM 'data/duckdb_benchmarks.parquet'
WHERE experiment = 'default_comparison' AND included_in_analysis
GROUP BY ALL;

-- Sum the per-query medians within a workload. These are constructed totals.
SELECT workload, instance_type, physical_cores, count(*) AS queries,
       sum(samples) AS timed_calls, round(sum(median_ms)/1000, 3) AS sum_medians_s,
       countif(spilled_bytes > 0) AS profiles_with_spill
FROM matched_64
GROUP BY ALL ORDER BY workload, sum_medians_s;

-- Compare the three timings and historical compute estimates for each query.
CREATE OR REPLACE TEMP VIEW matched_winners AS
SELECT workload, query_id,
       round(max(median_ms) FILTER (instance_type = 'm8a.16xlarge'), 2) AS amd_ms,
       round(max(median_ms) FILTER (instance_type = 'm8gd.16xlarge'), 2) AS graviton4_ms,
       round(max(median_ms) FILTER (instance_type = 'm9gd.16xlarge'), 2) AS graviton5_ms,
       round(max(median_ms) FILTER (instance_type = 'm8id.16xlarge'), 2) AS intel_ms,
       arg_min(instance_type, median_ms) AS fastest,
       arg_min(instance_type, on_demand_usd) AS lowest_on_demand,
       arg_min(instance_type, spot_usd) AS lowest_spot
FROM matched_64
GROUP BY workload, query_id;

SELECT * FROM matched_winners ORDER BY workload, query_id;

-- Each of the 37 queries gets one vote per column, regardless of duration.
SELECT instance_type,
       countif(instance_type = fastest) AS fastest_queries,
       countif(instance_type = lowest_on_demand) AS lowest_on_demand_cost,
       countif(instance_type = lowest_spot) AS lowest_spot_cost
FROM (SELECT DISTINCT instance_type FROM matched_64) CROSS JOIN matched_winners
GROUP BY instance_type ORDER BY instance_type;

-- Inspect all four calls with their settings and their order on the host.
SELECT instance_type, physical_cores, threads, memory_limit, pin_threads,
       json_extract_string(extra_parameters, '$.storage') AS storage,
       pass_number, sample_number, execution_order, round(wall_time_ms, 2) AS ms
FROM 'data/duckdb_benchmarks.parquet'
WHERE experiment = 'default_comparison' AND included_in_analysis
  AND query_id = 'group_customer'
ORDER BY instance_type, execution_order, sample_number;
