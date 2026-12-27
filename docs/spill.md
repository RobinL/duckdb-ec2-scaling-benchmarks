# When does DuckDB spill to disk?

In **57 of 600 profiles**, DuckDB reported writing intermediate data to temporary storage. The wide aggregation accounted for 42 of those profiles. The window query accounted for nine, the narrower customer aggregation for five and the sort for one. The other four queries recorded zero in every profile.

[Run the SQL examples](../examples/spill.sql) to count spills, compare temporary directories and inspect individual timings. Select `experiment = 'spill'` to isolate these measurements from the earlier memory-limit experiments.

## What changed when temporary files moved to gp3?

The same database stayed on local NVMe. We changed DuckDB's temporary directory between local NVMe and the gp3 root volume on the same machine. The table shows all six matched comparisons for `group_wide`, which computes 12 aggregates for each of 100 million customers. Each time is the median of four warm calls. The last column divides the gp3 median by the NVMe median.

| Instance | Sales rows | Threads | Memory limit | NVMe | gp3 | gp3 / NVMe |
|---|---:|---:|---:|---:|---:|---:|
| c8id.xlarge | 100M | 4 | 6.0 GiB | 39.07 s | 87.26 s | 2.23× |
| c8id.xlarge | 200M | 4 | 6.0 GiB | 104.08 s | 235.79 s | 2.27× |
| c8id.2xlarge | 100M | 8 | 12.2 GiB | 8.53 s | 26.99 s | 3.16× |
| c8id.2xlarge | 200M | 8 | 12.2 GiB | 38.84 s | 171.05 s | 4.40× |
| m8id.xlarge | 100M | 4 | 12.2 GiB | 17.34 s | 26.95 s | 1.55× |
| m8id.xlarge | 200M | 4 | 12.2 GiB | 76.48 s | 164.71 s | 2.15× |

The largest difference occurred on `c8id.2xlarge` with 200 million rows. The two separate profiles reported 12.33 GB spilled on NVMe and 11.52 GB on gp3. For comparison, the window query on `c8id.xlarge` at 200 million rows spilled about 0.25 and 0.27 GB and took 12.19 and 12.67 seconds respectively. The other 17 matched pairs reported zero spill on both media.

The 96 GiB gp3 volume was configured for 3,000 IOPS and 125 MiB/s and shared with the operating system. The ratios describe these machines, storage settings and queries. Caching and other activity can affect elapsed time. Comparing different instance types changes several resources at once.

## Experimental design

[Run the measurement loop locally](../benchmarks/README.md#disk-spilling-experiments) using the same eight queries and a smaller input.

* Each of `c8id`, `m8id` and `r8id` contributed one host at each size from `xlarge` through `2xlarge`, `4xlarge` and `8xlarge` (4–32 vCPUs). DuckDB 2.0.1 used its default memory limit, ranging from 6.0 to 198.1 GiB. The thread setting used half or all of the logical CPUs. The worker left `pin_threads` at `auto` and imposed no CPU mask.
* Each host generated a native database at 100M, 200M and 400M sales rows, with four generation threads, seed 20261221 and 100M distinct customers at each size. Row order within batches can vary. See `generation_parameters_json` for the recipe and `query_sql` for the executed SQL.
* Local temporary storage covered eight queries at both thread settings and all three sizes on every host (576 configurations). The queries were `sum`, `group_customer`, `distinct_customer`, `join_customer`, `sort`, `window`, `group_wide` and `join_wide`. The three hosts in the table repeated `sum`, `group_wide`, `window` and `sort` on gp3 with all vCPUs at 100M and 200M rows (24 configurations).
* The first pass shuffled configurations using 20261221 plus the input row count. The second reversed that order. Each stage ran in a fresh process with one warm-up and two timed calls. All 1,200 timing stages passed. Answers agreed across passes, threads, hosts and storage for each query and size. The reference hash records that shared answer. The separate calibration on `c8id.xlarge` is excluded.
* A third pass ran plain EXPLAIN and JSON EXPLAIN ANALYZE in a fresh process per configuration. All 600 profiles passed the operator checks. Each `profile_id` appears on four timing rows. Count each profile once, even when filtering to `sample_number = 1`, which still selects both timing passes.

## Reading the measurements

| Field | Scope |
|---|---|
| `mode` | Location of temporary files, `nvme` or `gp3`. `extra_parameters` also records the database medium, storage settings and diagnostic stage key. |
| `wall_time_ms`, `cpu_time_ms` | One timed call including result retrieval. Each stage shares a warm-up and has two calls. |
| `explain_analyze_json` → `system.total_bytes_spilled` | Cumulative spill bytes during the separate diagnostic. Also in `extra_metrics.total_bytes_spilled`. The diagnostic has its own cache state and timing. |
| `profile_peak_temp_dir_bytes` | Peak temporary directory size reported during that diagnostic. This can differ from cumulative bytes spilled. |
| `extra_metrics.io` | Linux `/proc/self/io` deltas per timed call. These include other process I/O and can reflect caching. They cannot isolate physical writes to the spill device. `warmup_io` and `diagnostic.io` cover separate calls. |
| `extra_metrics.process_peak_rss_kib` | Process lifetime high-water mark through the timing stage, including warm-up. Both samples share this value. `diagnostic_peak_rss_kib` covers the separate profiling process. |

The JSON in `extra_metrics` also includes sample start and end times in Unix seconds, diagnostic elapsed and CPU seconds, and the operator list. The campaign did not collect interval device samples or per-CPU placement maps. Empty monitoring fields are expected.
