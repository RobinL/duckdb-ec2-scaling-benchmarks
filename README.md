# DuckDB scaling benchmarks on Amazon EC2

[**Download the Parquet file**](data/duckdb_benchmarks.parquet?raw=1) · [Data dictionary](docs/data_dictionary.md) · [Methodology](#methodology) · [Limitations](docs/limitations.md)

This repository contains the **individual measurements, SQL and code** behind my study of how DuckDB scales on Amazon EC2. The [results file](data/duckdb_benchmarks.parquet?raw=1) contains 58,492 observations across six DuckDB builds and 27 EC2 instance types. It includes query timings, input recipes, machine and DuckDB settings, query plans where available and 3,886 distinct JSON execution profiles.

The 4.8 MiB Parquet file contains the results. To generate the input tables yourself, use the [input generators](generators/README.md). You can also [run the queries locally](benchmarks/README.md) or [explore the recorded results in SQL](#explore-the-results).

## Methodology

The main question was **how much faster does the same query get when DuckDB can use more threads?** For the two main scaling experiments, we generated the data before timing, opened the database read-only and ran one query at a time on an EC2 `r8id.96xlarge`. We varied DuckDB’s thread limit from 32 to 384 on that machine. This let us change the parallelism available to a query while keeping the machine’s RAM, storage and processor layout fixed.

### Why use two datasets?

Both datasets are generated. **TPC-H** gives us a familiar set of complete analytical queries. The **custom dataset** lets us change one part of a query at a time to understand why it scales the way it does.

#### TPC-H

We used DuckDB’s [TPC-H generator](generators/tpch.py) at scale factors 1, 10, 100, 1,000 and 10,000. Its 22 queries combine operations such as filtering, joining and aggregating across eight related tables. For example, Q6 estimates the revenue effect of discounts by filtering line items on ship date, discount and quantity, then summing `l_extendedprice * l_discount`.

Here are the first three lines of order 1 in `lineitem` at scale factor 1, with selected columns.

| l_orderkey | l_linenumber | l_partkey | l_quantity | l_extendedprice | l_discount | l_shipdate |
|---:|---:|---:|---:|---:|---:|---|
| 1 | 1 | 155190 | 17.00 | 21168.23 | 0.04 | 1996-03-13 |
| 1 | 2 | 67310 | 36.00 | 45983.16 | 0.09 | 1996-04-12 |
| 1 | 3 | 63700 | 8.00 | 13309.60 | 0.10 | 1996-01-29 |

These are unaudited measurements using DuckDB’s TPC-H extension and are not comparable to official TPC Benchmark Results.

#### Custom sales and string data

When a TPC-H query speeds up, it can be hard to tell which part benefited from the extra threads. In the custom workload, four queries sum the same `amount_cents` column over exactly the same sales. Changing just the grouping key gives us **100 categories, 1 million products, 10 million accounts or 100 million customers**. We can then see how the number of groups affects scaling at a fixed input size.

We ran 15 queries at each of four sizes, with 100 million, 400 million, 1.6 billion and 16 billion sales. The [custom generator](generators/synthetic.py) also creates store and customer tables for joins and an independent set of string pairs for a similarity calculation. The [input guide](generators/README.md#what-varies) explains how dates, prices and key frequencies vary.

Here are the first three transactions by ID from the 1.6 billion row recipe, with selected columns.

| transaction_id | transaction_ts | category_id | product_id | account_id | customer_id | amount_cents |
|---:|---|---:|---:|---:|---:|---:|
| 0 | 2023-01-01 10:55:47 | 3 | 267206 | 1333923 | 71024135 | 2526 |
| 1 | 2023-01-01 02:08:09 | 24 | 85903 | 1078818 | 24013452 | 13699 |
| 2 | 2023-01-01 15:49:48 | 94 | 2975 | 9549090 | 83585605 | 328 |

### How we timed each query

For each input size and DuckDB build in `tpch_versions` and `synthetic_scaling`, we used the following procedure.

1. Test each query at **32, 64, 128, 192, 256 and 384 threads**, shuffling the query and thread combinations for each pass.
2. For each combination, run the query once to warm up, then twice more for timing. Fetch the results as part of each timed call and check the answers against reference results.
3. Repeat for a second pass and take the **median wall time of the four timed calls**. At TPC-H scale factor 10,000 we ran just one pass, giving two timings per combination.
4. Calculate [speed-up](examples/thread_scaling.sql) by dividing the 32-thread median by the median at the chosen thread count. Scaling efficiency is speed-up divided by the increase in threads. For example, a 3× speed-up from 32 to 128 threads gives 75% efficiency.

These are warm timings on the same host. The [limitations](docs/limitations.md) explain what repeated calls can tell us about variability. We collected synthetic execution profiles in a separate pass. Use `wall_time_ms` for the timed calls and [profile metrics](examples/query_profiles.sql) to investigate where the work went.

### Other experiments

The [Windows, Linux, Parquet and S3 experiments](docs/reports.md) compare operating systems and measure how long it takes to get results when importing or downloading data. The report timings include setup. [Run the SQL](examples/reports.sql) to see when those upfront costs paid off.

The [experiment guide](docs/methodology.md) lists the other series and their measurement procedures. In particular, the [64-vCPU comparison](docs/default_comparison.md) changes machines, the [spilling study](docs/spill.md) varies temporary storage, and the [CPU placement study](docs/architecture.md) controls which cores DuckDB can use. For the latter’s TPC-H suite, sum the 22 query times within each round before taking the median across rounds.

## Which 64-vCPU instance was fastest?

The AMD `m8a.16xlarge` had the **lowest median time on 35 of 37 queries**. Intel led on TPC-H Q2 and Graviton4 on the synthetic date filter. The three machines differed in physical core count and storage. See the [matched comparison](docs/default_comparison.md) for the timings, historical cost estimates and limits of the comparison.

## How much does temporary storage matter?

With 200 million sales on a `c8id.2xlarge`, the wide customer aggregation took **38.84 s with local NVMe temporary files and 171.05 s with gp3**. The input database stayed on local NVMe in both cases. The [disk spilling study](docs/spill.md) covers 2,400 timed calls across 12 hosts. [Compare all 24 matched pairs](examples/spill.sql), including queries that recorded no spill.

## Does CPU placement matter?

At 96 threads on the same Intel host, the median time for 22 warm SF100 queries rose from **3.61 s to 4.74 s** when we moved 32 of the 96 workers to the second socket. Both configurations used three NUMA nodes. The [placement study](docs/architecture.md) includes the five rounds, CPU assignments, forced memory placements and comparisons with AMD and Graviton4. [Run the SQL](examples/architecture.sql) or [inspect the Linux workers](benchmarks/placement/README.md).

## Try it in DuckDB

How many threads should a DuckDB query use? For one aggregation over 1.6 billion sales, the median time fell from **4.72 seconds at 32 threads to 1.20 seconds at 192 threads**. At 384 threads it rose to **1.63 seconds**. You can use the individual measurements to see how that pattern changes with the query, input size, machine and DuckDB build.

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

* For query latency, filter on `included_in_analysis AND measurement_type = 'query'`. This selects 56,148 observations. Pick an experiment before comparing versions or machines. For `arch_tpch` the 22 samples within each stage are distinct queries. Keep all of them to reproduce suite totals.
* Each timed call has its own row. Several calls may share a stage, warm-up and sampled resource readings. Use `sample_number = 1` to look at stages once each.
* Most profiles come from a separate diagnostic execution. Count distinct `profile_id` values when analysing profiles. A missing measurement is null.
* The complete file also includes batches, throughput windows, generation, diagnostics and excluded pilots. See the [experiment guide](docs/methodology.md) for the differences.

## Explore the results

Each SQL file runs independently from the repository root.

| Question | Example |
|---|---|
| How do Windows and Linux compare? When should I import Parquet or download from S3? | [OS and report timings](examples/reports.sql) |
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
