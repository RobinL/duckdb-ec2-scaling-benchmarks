-- Run in DuckDB from the repository root.
CREATE OR REPLACE TEMP VIEW architecture AS
SELECT *, (extra_parameters::JSON->>'active_cores')::INT AS cores_used,
       json_array_length(extra_parameters, '$.active_sockets') AS sockets_used,
       extra_parameters::JSON->'active_nodes' AS nodes_used,
       (extra_parameters::JSON->>'threads_per_core')::INT AS threads_per_core
FROM 'data/duckdb_benchmarks.parquet'
WHERE included_in_analysis AND (starts_with(experiment, 'arch_') OR experiment = 'smt');

-- Sum the 22 timed calls first. This also keeps the duplicate masks G and 96 separate.
WITH suites AS (
    SELECT run_id, instance_type, mode, threads, cores_used, sockets_used,
           nodes_used, stage_id, sum(wall_time_ms) / 1000 AS seconds
    FROM architecture WHERE experiment = 'arch_tpch' AND scale_factor = 100
    GROUP BY ALL HAVING count(*) = 22 AND count(DISTINCT query_id) = 22
)
SELECT instance_type, run_id, mode, threads, cores_used, sockets_used, nodes_used,
       count(*) AS rounds, round(median(seconds), 3) AS median_seconds
FROM suites GROUP BY ALL ORDER BY instance_type, median_seconds;

-- Which queries explain the difference between modes E and F?
WITH timings AS (
    SELECT query_id, median(wall_time_ms) FILTER (mode = 'E') AS one_socket,
           median(wall_time_ms) FILTER (mode = 'F') AS two_sockets
    FROM architecture
    WHERE experiment = 'arch_tpch' AND instance_type = 'r8id.96xlarge' AND mode IN ('E','F')
    GROUP BY query_id
)
SELECT *, two_sockets - one_socket AS extra_ms FROM timings ORDER BY extra_ms DESC;

-- Compare 32 and 64 threads across processor families on the billion-row inputs.
SELECT instance_type, threads, cores_used, threads_per_core, workload, query_id,
       count(*) AS rounds, round(median(wall_time_ms), 1) AS median_ms
FROM architecture
WHERE experiment = 'arch_fleet' AND workload IN ('scaled','fixed','strings')
  AND threads IN (32,64) AND vcpus IN (64,128)
GROUP BY ALL ORDER BY workload, query_id, instance_type, threads;

-- SMT, socket placement and forced memory placement. Keep input sizes separate.
SELECT experiment, instance_type, workload, input_rows, query_id, mode, threads,
       cores_used, threads_per_core, nodes_used, sockets_used,
       extra_parameters::JSON->>'memory_node' AS memory_node,
       count(*) AS rounds, round(median(wall_time_ms), 2) AS median_ms
FROM architecture
WHERE experiment IN ('smt','arch_remote','arch_placement')
GROUP BY ALL ORDER BY experiment, instance_type, workload, query_id, mode;
