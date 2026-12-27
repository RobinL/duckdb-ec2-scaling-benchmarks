# DuckDB scaling benchmarks on Amazon EC2

[**Download the Parquet file**](data/duckdb_benchmarks.parquet?raw=1) · [Data dictionary](docs/data_dictionary.md) · [Methodology](docs/methodology.md) · [Limitations](docs/limitations.md)

How many threads should a DuckDB query use? For one aggregation over 1.6 billion sales, the median time fell from **4.72 seconds at 32 threads to 1.20 seconds at 192 threads**. At 384 threads it rose to **1.63 seconds**. You can use the individual measurements to see how that pattern changes with the query, input size, machine and DuckDB build.

The December 2026 dataset contains **55,830 observations** across six DuckDB builds and 26 EC2 instance types. A single 4.6 MiB Parquet file holds the timings, query SQL, input recipes, hardware settings and available execution plans. It includes 3,715 distinct JSON execution profiles. The generated input tables are separate and can be large.

## Which 64-vCPU instance was fastest?

The AMD `m8a.16xlarge` had the **lowest median time on 35 of 37 queries**. Intel led on TPC-H Q2 and Graviton4 on the synthetic date filter. The three machines differed in physical core count and storage. See the [matched comparison](docs/default_comparison.md) for the timings, historical cost estimates and limits of the comparison.

## How much does temporary storage matter?

With 200 million sales on a `c8id.2xlarge`, the wide customer aggregation took **38.84 s with local NVMe temporary files and 171.05 s with gp3**. The input database stayed on local NVMe in both cases. The [disk spilling study](docs/spill.md) covers 2,400 timed calls across 12 hosts. [Compare all 24 matched pairs](examples/spill.sql), including queries that recorded no spill.

## Does CPU placement matter?

At 96 threads on the same Intel host, the median time for 22 warm SF100 queries rose from **3.61 s to 4.74 s** when we moved 32 of the 96 workers to the second socket. Both configurations used three NUMA nodes. The [placement study](docs/architecture.md) includes the five rounds, CPU assignments, forced memory placements and comparisons with AMD and Graviton4. [Run the SQL](examples/architecture.sql) or [inspect the Linux workers](benchmarks/placement/README.md).

## Try it in DuckDB

Run this from the repository root to reproduce the aggregation example. The query groups sales by customer on an `r8id.96xlarge` using DuckDB 2.0.1.

```sql
SELECT threads,
       count(*) AS samples,
       round(median(wall_time_ms), 1) AS median_ms,
       round(sum(cpu_time_ms) / sum(wall_time_ms), 1) AS mean_cpus
FROM 'data/duckdb_benchmarks.parquet'
WHERE included_in_analysis
  AND experiment = 'synthetic_scaling'
  AND duckdb_version = '2.0.1'
  AND query_id = 'group_customer'
  AND input_rows = 1600000000
GROUP BY threads
ORDER BY threads;
```

| Threads | Samples | Median ms | Mean CPUs used |
|---:|---:|---:|---:|
| 32 | 4 | 4,716.7 | 29.8 |
| 64 | 4 | 3,250.6 | 60.5 |
| 128 | 4 | 1,916.7 | 116.2 |
| 192 | 4 | 1,201.6 | 119.9 |
| 256 | 4 | 1,669.0 | 118.5 |
| 384 | 4 | 1,632.1 | 150.0 |

When the repository is public, DuckDB can read the file directly over HTTPS. Replace the local path in the SQL with this URL. For reproducible analyses, replace `main` with the commit SHA you used.

```text
https://raw.githubusercontent.com/RobinL/duckdb-ec2-scaling-benchmarks/main/data/duckdb_benchmarks.parquet
```

## Choose the right rows

* For query latency, filter on `included_in_analysis AND measurement_type = 'query'`. This selects 53,486 observations. Pick an experiment before comparing versions or machines. For `arch_tpch` the 22 samples within each stage are distinct queries. Keep all of them to reproduce suite totals.
* Each timed call has its own row. Several calls may share a stage, warm-up and sampled resource readings. Use `sample_number = 1` to look at stages once each.
* Most profiles come from a separate diagnostic execution. Count distinct `profile_id` values when analysing profiles. A missing measurement is null.
* The complete file also includes batches, throughput windows, generation, diagnostics and excluded pilots. See the [experiment guide](docs/methodology.md) for the differences.

## Explore the results

Each SQL file runs independently from the repository root.

| Question | Example |
|---|---|
| How do Intel, AMD and Graviton4 compare at 64 vCPUs? | [Matched workloads and costs](examples/default_comparison.sql) |
| Which queries spilled and how did temporary storage affect latency? | [Disk spilling](examples/spill.sql) |
| How do sockets, hyperthreading and memory placement affect query times? | [CPU placement and architecture](examples/architecture.sql) |
| What experiments are available? What does one observation look like? | [Inventory and transposed row](examples/getting_started.sql) |
| How does each query scale? Which thread count was fastest? | [Thread scaling](examples/thread_scaling.sql) |
| What changed between DuckDB 1.5.6 and 2.0.1? | [Version comparison](examples/version_comparison.sql) |
| How do memory, temporary space and operator profiles vary? | [Execution profiles](examples/query_profiles.sql) |
| What do warm-ups, RSS and device samples show? | [Stage measurements](examples/stage_metrics.sql) |
| How do concurrent processes affect completions per second? | [Throughput](examples/throughput.sql) |
| What would 1,000 back-to-back calls cost at the launch estimate? | [Cost model](examples/cost.sql) |

## Verify or run locally

With Python 3.12 and the [pinned DuckDB dependency](requirements.txt), run the file checks and examples.

```sh
python -m pip install -r requirements.txt
python verify.py
```

The [input generators](generators/README.md) and [local benchmark runner](benchmarks/README.md) let you try the 15 native synthetic queries and 22 DuckDB TPC-H extension queries on a smaller machine. No AWS account is needed.

## Citation and reuse

Robin Linacre, *DuckDB scaling benchmarks on Amazon EC2*, December 2026. Please identify the commit used in your analysis. [Citation metadata](CITATION.cff) · [File checksum](data/SHA256SUMS)

Original data and documentation are [CC BY 4.0](licenses/CC-BY-4.0.txt). Original code is [MIT licensed](licenses/MIT.txt). See [licensing and third-party notices](LICENSE) for the scope of each licence.

### THE TPC SOFTWARE IS AVAILABLE WITHOUT CHARGE FROM TPC.

The TPC-H query texts come from DuckDB’s [tpch extension](https://github.com/duckdb/duckdb/tree/main/extension/tpch/dbgen/queries). See the [TPC agreement](licenses/TPC.txt) and [DuckDB notice](licenses/DuckDB.txt). These research measurements are unaudited and **are not comparable to official TPC Benchmark Results**.
