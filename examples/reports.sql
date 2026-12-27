-- Run from the repository root. Each query call appears once.
CREATE OR REPLACE TEMP VIEW report_calls AS
SELECT *, extra_metrics::JSON AS m
FROM 'data/duckdb_benchmarks.parquet'
WHERE included_in_analysis AND experiment IN
    ('os_probe', 'parquet_import', 'parquet_reports', 's3_reports');

-- Sum the 22 individual medians. Keep the baseline Python modes only.
WITH timings AS (
    SELECT scale_factor, split_part(os_platform, '-', 1) AS system_name,
           CASE WHEN mode='cli' THEN 'CLI' ELSE 'Python' END AS interface_name,
           query_id, median(wall_time_ms) AS ms
    FROM report_calls
    WHERE experiment='os_probe' AND threads=vcpus
      AND (mode='cli' OR (scale_factor=10 AND mode='default')
                      OR (scale_factor=100 AND mode='suite'))
    GROUP BY ALL
)
SELECT scale_factor, system_name, interface_name, count(*) AS queries,
       round(sum(ms)/1000, 3) AS suite_seconds
FROM timings GROUP BY ALL ORDER BY 1,2,3;

-- The same cumulative clock is attached to all four calls in a report.
WITH reports AS (
    SELECT mode, (m->>'iteration')::INTEGER AS n,
           max((m->>'report_seconds')::DOUBLE) AS seconds
    FROM report_calls WHERE experiment='parquet_reports' GROUP BY ALL
)
SELECT n, max(seconds) FILTER (mode='direct') AS direct_s,
       max(seconds) FILTER (mode='selected') AS selected_s,
       max(seconds) FILTER (mode='full') AS full_s
FROM reports GROUP BY n ORDER BY n;

-- Separate codec experiment. The first pass requested eviction of input files.
SELECT workload AS codec, mode, pass_number, query_id,
       median(wall_time_ms) AS median_ms
FROM report_calls WHERE experiment='parquet_import'
GROUP BY ALL ORDER BY 1,2,3,4;

-- S3 cumulative clocks include setup and any download. Exclude the two extra calls.
SELECT workload AS layout, mode,
       avg((m->>'cumulative')::DOUBLE) FILTER (sample_number=1) AS first_answer_s,
       avg((m->>'cumulative')::DOUBLE) FILTER (sample_number=4) AS one_report_s,
       avg((m->>'cumulative')::DOUBLE) FILTER (sample_number=20) AS five_reports_s
FROM report_calls WHERE experiment='s3_reports' AND (m->>'in_report')::BOOLEAN
GROUP BY ALL ORDER BY 1,2;
