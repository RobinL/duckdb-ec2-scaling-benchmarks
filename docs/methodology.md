# How the benchmarks were measured

[Data dictionary](data_dictionary.md) · [Limitations](limitations.md) · [Local reproduction](../benchmarks/README.md)

## Choosing observations

[Windows, Linux, Parquet imports and S3](reports.md) covers 2,662 calls. The OS comparison uses query medians. For the report experiments, use the recorded cumulative clocks to include setup costs.

[Matched 64-vCPU comparison](default_comparison.md) covers 37 queries on three hosts. Take the median of the four calls per host and query, then sum those medians within each workload. These are different measurements from `arch_tpch` suite rounds.

[Disk spilling](spill.md) covers 12 runs at the default memory limit. Use `mode` to distinguish temporary storage and `profile_id` to count the 600 separately profiled configurations once each.

[CPU placement and processor comparisons](architecture.md) covers the 19 added runs, including the placement keys and example results. In `arch_tpch`, sample numbers 1–22 identify different queries within one timed suite. Sum their times within each stage before taking the median across rounds. Keep the `mode` column when grouping. The same thread count can use several CPU layouts.

Use `included_in_analysis` to select the 57,042 observations from the retained series. For individual query latency, also filter on `measurement_type = 'query'` and select a specific experiment. This leaves 56,148 query observations across the collection. The other retained measurements cover batches, throughput windows, generation and RAM diagnostics. Warm-up timings are stored in separate columns where available. Null means unavailable or inapplicable. Zero is a recorded value.

The unique observation key is **(`run_id`, `stage_id`, `sample_number`)**. Samples within a stage share a setup and usually a warm-up. They are repeated measurements on the same host. Pool repeated calls for a query median. For an `arch_tpch` suite median, sum all 22 query times per stage first. Compare thread counts within a fixed experiment, query, input, build, host type, storage format and execution policy. The available thread counts vary across machines. The measurements using the DuckDB TPC-H extension are unaudited and are not comparable to official TPC Benchmark Results.

| Experiment | What varies |
|---|---|
| `os_probe` | CLI, Python and diagnostic modes on Linux and Windows at SF10 and SF100. |
| `parquet_import`, `parquet_reports`, `s3_reports` | Codecs, import strategies and remote versus downloaded reports. |
| `default_comparison` | Three general-purpose hosts running 22 TPC-H SF100 queries and 15 synthetic queries at 64 threads. Filter by `workload` to separate them. |
| `spill` | Eight queries, three input sizes and two thread counts with local NVMe temporary storage. A subset also used gp3. |
| `smt` | 32 versus 64 threads on one or two NUMA nodes, with verified affinity. |
| `arch_fleet`, `arch_pilot` | Intel, AMD and Graviton4 synthetic queries. The calibration pass is excluded. |
| `arch_placement`, `arch_remote` | Controlled socket, core and memory placement on a 384-vCPU Intel host. |
| `arch_tpch` | TPC-H SF100 across seven hosts. Each stage contains 22 different queries. |
| `tpch_versions` | 22 queries, scales 1 through 10,000, versions and threads. SF10,000 has one build and two samples per cell. Other scales have four. |
| `tpch_fleet`, `low_tpch` | Additional hosts and the separate 1–64 thread sweep. The original fleet's 384-vCPU DuckDB 2.0.0 rows appear once under `tpch_versions`. |
| `synthetic_scaling`, `low_synthetic`, `parquet` | Synthetic data size, versions, threads and file format. The Parquet study also includes native controls. |
| `field_guide` | Use `workload` for joins, layout, outlier, pressure, settings, shape and size. |
| `gradients`, `spectrum` | Group counts, hashing work, query shape and data size. |
| `ram`, `ram_trace` | Memory limits and separate instrumented executions. Trace counters are in `extra_metrics`. |
| `ec2`, `placement`, `scaling` | Initial comparison, CPU and memory placement, virtualised and bare-metal hosts. Paired hosts retain individual run IDs. |
| `dev_comparison`, `three_versions` | Interleaved CLI builds. The original CLI timer rounds elapsed times to milliseconds. |
| `may`, `top_customers` | Process layouts and end-to-end batches. May includes setup overhead where measured. Top customers includes dispatch, fetch and merge. |
| `throughput` | Independent processes over a common window. The runner failed during reporting after all 108 windows passed validation. |
| `tpch_generation` | Generation, checkpoint, count and close. |
| `tpch_pilot`, `synthetic_scaling_pilot`, `synthetic_scaling_pilot_profiles` | Excluded observations from superseded inputs, interrupted runs and a diagnostic rerun. |

## Reading profiles

There are **3,886 distinct JSON execution profiles** and 24 text profiles. Plain EXPLAIN describes a plan and carries no measured operator timings. TPC-H version and fleet runs have plain plans only. Low-thread TPC-H has SQL and timings only. Some gradient configurations were deliberately profiled at selected thread counts.

A separate diagnostic can be attached to multiple timed samples. **Deduplicate by `profile_id`** before counting or averaging profiles. Use `wall_time_ms` for the benchmark and `profile_latency_ms` for the diagnostic. Profiling adds overhead. Peak memory and temporary space can reflect earlier work in the same connection. DuckDB I/O counters and kernel I/O counters have different scopes.

The JSON columns are UTF-8 strings. Cast to JSON for exploration. The exporter preserves DuckDB's nested structures, with worker scratch directories replaced by `<run>`. Older profiles use root counters and `children`. Newer profiles use `query`, `io`, `system` and `operator`. Some SQL uses views, replacement scans or bound file parameters and needs the original setup to run.

## Reproducing and interpreting stages

There are **24,554 stages** across the 58,492 observations, including pilots. A stage can contain several samples. Use `sample_number = 1` to count stages or compare resource readings. Keep all samples to compute query medians. See [stage metrics](../examples/stage_metrics.sql) for worked examples.

| Available information | Stages with data |
|---|---:|
| Generation SQL, parameters, query settings and stage timestamps | 24,154 |
| Reference hash | 22,115 |
| CPU topology | 17,919 |
| Both warm-up elapsed and CPU times | 15,898 |
| Operating system, kernel and monitoring logs | 14,416 |
| At least one process memory reading within the stage | 9,403 |
| At least one complete disk sampling interval within the stage | 5,355 |

### Inputs and validation

Review `generation_sql` before executing it. Some scales generate billions of rows. Work in an empty database and directory with enough space. Replace `<run>` in paths and create required output directories first. Reopen the generated data with the benchmark settings before timing. Query parameters, worker file assignments and multi-process orchestration may require the original runner.

* **Recorded DDL** comes from the field guide, gradient and top-customer setup records. Generation settings and statements are assembled in execution order. The original runner also performs checkpoints, validation and file management.
* **Reconstructed SQL** expresses the input logic using the generator code and saved parameters. Physical row order, compression, file boundaries and row groups can differ. For synthetic scaling, the SQL creates the tables needed by the selected query using a single range. The original generator used batched offsets, a fixed calendar and a separate database build. The recipe records batch sizes and domains. For the May data, the SQL combines 100 input files into one logical range. For spectrum and RAM, repeated copies come from the same expression instead of an attached seed database. TPC-H requires the tpch extension, the indicated generator version and the relevant storage compatibility when creating the database.
* **Seeds** for data and shuffled execution order have different meanings. The original synthetic campaigns were checked by reconstructing their saved permutations. Deterministic arithmetic inputs and TPC-H have no separate recorded data seed. A null seed does not imply random data.
* **Reference hashes** identify expected results, not individual timed answers. The original TPC-H hashes are preserved. Elsewhere the export hashes the saved expected result with Python `hashlib.sha256(json.dumps(reference, default=str).encode()).hexdigest()`. The May reference is assembled from the job's expected date and count pairs with the constant synthetic name. Single aggregate rows can be flat arrays while multi-row answers are nested. Preserve types, order and formatting. Floating-point tolerances and tied rankings can admit valid results with different hashes. Generation-only stages have no query answer. The new architecture synthetic runs store measured answer hashes in `extra_metrics` and leave the reference column null. For `arch_tpch`, the first warm-up supplied reference hashes.

### Monitoring and settings

The two timestamps delimit the **whole recorded stage**, usually a set of timed calls after warm-up. For CLI timings the end is derived from elapsed time. May's query span can be shorter than its end-to-end batch time. Separate profile timings are independent of these windows.

RSS is the maximum recorded process-tree resident set within the stage. Multiple processes can count shared pages more than once. Sampling can miss short peaks. Disk rates include other activity on the physical EC2 instance-store devices selected from the run's hardware inventory. They exclude root EBS, partitions and duplicate RAID layers. Rates sum across local devices, then average over time using only complete intervals inside the stage with valid read and write counters on every device. The peak is the largest interval rate. Zero samples or intervals means the monitor ran without sufficient coverage. Null counts mean there was no log. Both cases leave the corresponding measurements null.

The settings JSON combines captured current settings with explicit connection options from the job code. It includes worker settings where recorded. The runners queried selected settings, so the JSON cannot recover every DuckDB default. Local paths and infrastructure identifiers are omitted. No machine details were filled from another run just because it had the same instance type.

## Collection checks

The original export was checked against the article tables for individual measurements and medians in the five scaling series, the field guide and top-customer medians, and the throughput windows. The [verification script](../verify.py) checks the public snapshot without needing the original run archives.
