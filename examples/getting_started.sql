-- Run from the repository root in DuckDB.
CREATE OR REPLACE TEMP VIEW benchmarks AS
FROM 'data/duckdb_benchmarks.parquet';

-- Inventory, including excluded pilots.
SELECT experiment, measurement_type, included_in_analysis, count(*) AS observations,
       count(DISTINCT profile_id) AS profiles
FROM benchmarks
GROUP BY ALL
ORDER BY experiment, measurement_type;

-- One observation transposed. Casting to text lets UNPIVOT mix column types.
WITH sample AS (
    SELECT COLUMNS(*)::VARCHAR
    FROM benchmarks
    WHERE experiment = 'tpch_versions' AND duckdb_version = '1.5.6'
      AND scale_factor = 1 AND query_id = 'tpch_q01' AND threads = 32
      AND pass_number = 1 AND sample_number = 1
)
SELECT * FROM sample UNPIVOT INCLUDE NULLS (value FOR field IN (COLUMNS(*)));
