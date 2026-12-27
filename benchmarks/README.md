# Run the single-query experiments locally

Use a fresh output directory for each run. From the repository root, install the dependency in a Python 3.12 environment, build a small database and run two passes.

```sh
python -m pip install -r requirements.txt
python generators/synthetic.py --rows 10000 --threads 2 --output local/sales.duckdb --audit
python benchmarks/run.py synthetic local/sales.duckdb --threads 1 2 --output local/sales-results --profiles
```

To run a subset, add `--queries sum group_customer join_store`. Pass `--pin-threads on` and `--memory-limit 8GB` to set those options on a suitable host. The defaults use DuckDB’s own pinning and memory policy. Use a database generated with pairs for the `jaro` query.

For the TPC-H workload, first [prepare the extension](../generators/README.md). The runner uses the exact SQL from the dataset. Only the input generator needs the extension installed.

```sh
python generators/tpch.py --scale 0.01 --threads 2 --output local/tpch.duckdb
python benchmarks/run.py tpch local/tpch.duckdb --threads 1 2 --output local/tpch-results
```

## What the runner measures

The runner checks the snapshot against its SHA-256 manifest, reads the selected query texts and opens the input database read-only. It shuffles query and thread combinations for each pass. Each combination gets one warm-up and two timed executions by default. Timings include fetching results. Set `--passes`, `--repeats` or `--seed` to change the design.

* `timings.csv` contains individual calls. The warm-up repeats on both sample rows. CPU time measures the process across threads.
* `settings.json` records build, settings and schedule parameters.
* `--profiles` runs a separate diagnostic for each combination after all timings. Each JSON file under `profiles/` comes from a fresh connection. This is optional even for campaigns that lack historical profiles.

The first warm-up supplies a consistency check for later results, with tolerance for floating point. A mismatch stops the run. Tied results in a different order can also trigger this check. Treat output from a failed run as incomplete.

## Matched 64-vCPU comparison

The [matched comparison](../docs/default_comparison.md) used DuckDB 2.0.1 on one host of each type. The `--default-comparison` option replays both recorded timing passes and collects separate profiles. After [preparing the TPC-H extension](../generators/README.md), try a small run first.

```sh
python generators/tpch.py --scale 0.01 --threads 2 --output local/matched-tpch.duckdb
python benchmarks/run.py tpch local/matched-tpch.duckdb --default-comparison --threads 2 --output local/matched-tpch
python generators/synthetic.py --rows 120000 --threads 2 --output local/matched-sales.duckdb
python benchmarks/run.py synthetic local/matched-sales.duckdb --default-comparison --threads 2 --memory-limit 2GB --output local/matched-sales
```

To use the original sizes, set `--scale 100`, `--rows 1600000000` and `--threads 64` for both generation and timing, keeping string pairs enabled. Remove the `2GB` override so the synthetic runner uses the recorded 200 GB limit and thread pinning. TPC-H uses the host defaults. The two full databases together occupied about 102 GB per host before temporary files. Use fresh output paths and a machine with enough RAM and disk space.

The local runner uses the saved SQL and timing order. It checks consistency against each query's first warm-up. The EC2 workers generated separate reference answers and recorded hardware telemetry. Local tests use your machine's CPU layout, storage and caches.

## Disk spilling experiments

The [spill runner](spill.py) follows the [disk spilling study](../docs/spill.md). It uses DuckDB 2.0.1 and the same SQL as the archived runs. Try a small input first on Linux or macOS.

```sh
python generators/synthetic.py --rows 10000 --threads 4 --no-pairs --output local/spill.duckdb
python benchmarks/spill.py local/spill.duckdb --threads 1 2 --nvme-temp local/scratch --output local/spill-results
```

The small run checks the workflow and may use no temporary space. To match the EC2 inputs, build a separate file for each of 100000000, 200000000 and 400000000 rows on local NVMe. Use the default seed and four generation threads. Allow space for both the database and temporary files. Pass half and all logical CPUs to `--threads`. Leave `--queries` unset for all eight queries or select a subset such as `--queries group_wide window`.

For the matched comparison, keep the database and `--nvme-temp` on local NVMe and add `--gp3-temp` with a directory on the gp3 filesystem. This adds four queries at the highest specified thread count for inputs up to 200 million rows. The runner checks for separate filesystems. The storage labels describe the paths you supply, so verify the underlying devices yourself.

Each timing stage runs in a fresh process with one warm-up and two timed calls. Pass two reverses pass one. A third pass collects plans and profiles in separate processes. The worker checks answers, row counts and profile operators. Output includes `settings.json` and one JSON file per stage. Timings in the files are seconds. Process I/O deltas require Linux. This runner leaves DuckDB's memory limit at the host default and does not provision storage or reproduce the calibration step.

## CPU placement experiments

See the separate [Linux placement workers](placement/README.md) for the original CPU affinity, memory binding and architecture tests. They use DuckDB 2.0.0 and require matching hardware.

## Scope

This is a portable adaptation of the measurement loop for a single DuckDB build. For a cross-version experiment, use separate Python environments and read the same completed, compatible database. The small examples are for testing the workflow. They have different input sizes, resource limits and thread settings from the EC2 runs.

The original campaigns also controlled build order, checked answers against independent references where available and collected host telemetry. The local runner does not reproduce those controls, EC2 deployment, CPU affinity experiments or concurrent batches. The [methodology](../docs/methodology.md) describes the historical data.
