# Data dictionary

Each of the 55,830 rows has 85 columns. Types below are DuckDB types. JSON documents are stored as UTF-8 strings. Cast them with `::JSON`. See [methodology](methodology.md) for the experiment names and units of observation.

The key is `(run_id, stage_id, sample_number)`. Use `sample_number = 1` when counting stages. To see one observation vertically, run [getting started](../examples/getting_started.sql).

## Identity and selection

| Column | Type | Meaning |
|---|---|---|
| `experiment`, `workload` | `VARCHAR` | Campaign and workload or sub-study. |
| `run_id`, `stage_id` | `VARCHAR` | Collected run or campaign folder ID and stage name within it. |
| `execution_order` | `INTEGER` | One-based position in the saved stage sequence. Gaps can reflect diagnostic stages. |
| `block`, `pass_number` | `VARCHAR`, `INTEGER` | Original block or repetition label and its integer value where numeric. |
| `sample_number`, `warmup_executions` | `INTEGER` | One-based sample within stage and warm-ups per stage or worker. In `arch_tpch`, the sample is the query number within the suite. |
| `measurement_type` | `VARCHAR` | `query`, `batch`, `throughput_window`, `generation` or `profile`. |
| `validation_status`, `included_in_analysis`, `exclusion_reason` | `VARCHAR`, `BOOLEAN`, `VARCHAR` | Stage outcome, selection flag and reason for exclusion. A passing stage can belong to an incomplete run. |

## Hardware and cost

| Column | Type | Meaning |
|---|---|---|
| `instance_type`, `bare_metal`, `cpu_model` | `VARCHAR`, `BOOLEAN`, `VARCHAR` | EC2 type, metal designation and reported processor. Reviewed campaign host types come from the campaign design. |
| `vcpus`, `physical_cores`, `numa_nodes`, `memory_gib` | `INTEGER`, `INTEGER`, `INTEGER`, `DOUBLE` | Logical CPUs, reported physical cores, visible nodes and OS-visible RAM in binary GiB. |
| `hourly_cost_usd` | `DOUBLE` | Historical launch estimate in USD/hour including root storage where available. |

## Execution settings

| Column | Type | Meaning |
|---|---|---|
| `duckdb_version`, `duckdb_engine_version`, `duckdb_commit` | `VARCHAR` | Package or build label, engine tag and short source ID. Use commit to distinguish development builds. |
| `threads`, `processes` | `INTEGER` | Configured threads per worker and number of processes in this observation. |
| `pin_threads`, `numa_policy`, `mode` | `VARCHAR` | DuckDB setting, CPU or memory placement policy and experiment-specific case or layout. In `spill`, `mode` identifies the temporary directory medium (`nvme` or `gp3`). |
| `memory_limit` | `VARCHAR` | DuckDB memory limit per connection or process as reported, including units. |
| `storage_format`, `storage_compatibility` | `VARCHAR` | Main input format and native database compatibility setting. |
| `generator_version`, `generation_threads` | `VARCHAR`, `INTEGER` | Build and thread count used to generate the input where known. |

## Input and SQL

| Column | Type | Meaning |
|---|---|---|
| `query_id`, `query_sql` | `VARCHAR` | Query label within workload and SQL or parameterised worker statement. |
| `scale_factor`, `input_rows`, `database_bytes` | `INTEGER`, `BIGINT`, `BIGINT` | TPC-H scale, study input size or primary table rows, and native file size. Where TPC-H table counts were recorded, Q1 uses lineitem and `extra_parameters` holds the counts. The architecture suites recorded scale only. |
| `group_cardinality`, `result_rows` | `BIGINT` | Target group count where recorded and number of fetched rows when explicitly recorded. |

## Measured performance

| Column | Type | Meaning |
|---|---|---|
| `wall_time_ms`, `cpu_time_ms`, `avg_cpus_used` | `DOUBLE` | Elapsed and process CPU milliseconds, then CPU time divided by elapsed time. Multi-worker CPU is summed. |
| `queries_completed`, `queries_per_second`, `batch_qps` | `INTEGER`, `DOUBLE`, `DOUBLE` | Count, sum of worker completion rates, and total count divided by full window seconds including drain. |

## Plans and diagnostics

| Column | Type | Meaning |
|---|---|---|
| `explain_json`, `explain_text` | `VARCHAR` | Plain plan in the recorded format. Initial analytical trials share setup plans by query. |
| `profile_id`, `profile_scope` | `VARCHAR` | Diagnostic run/stage key and `separate_execution` or `same_execution`. |
| `explain_analyze_json`, `profile_text` | `VARCHAR` | Execution profile in native JSON structure or text query tree. |
| `profile_cpu_time_ms`, `profile_latency_ms` | `DOUBLE` | DuckDB profile CPU and elapsed milliseconds. |
| `profile_peak_buffer_memory_bytes`, `profile_peak_temp_dir_bytes` | `BIGINT` | DuckDB peak buffer and temporary directory sizes in bytes. |
| `profile_bytes_read`, `profile_bytes_written` | `BIGINT` | DuckDB I/O counters in bytes. |
| `extra_parameters` | `VARCHAR` | JSON with study-specific settings, CPU masks, table sizes, build or layout information. For `default_comparison`, `storage` describes the medium used for input and temporary files. For `spill`, includes `database_medium`, `temp_medium`, `memory_policy` and `profile_stage_id`. |
| `extra_metrics` | `VARCHAR` | JSON with stage I/O, trace counters, worker intervals or setup costs. Stage values repeat across samples. For the [64-vCPU comparison](default_comparison.md), `generation_seconds` applies to the whole input build and `cost_per_1000_usd` gives the historical on-demand and Spot compute estimates per host and query. For [disk spilling](spill.md), `io` covers one timed call, `process_peak_rss_kib` covers its stage and `total_bytes_spilled` comes from a separate diagnostic. For `arch_tpch`, CPU time and warm-up time are suite totals here. See the [placement field guide](architecture.md). Original timing fields are in seconds and trace clock counters in nanoseconds. |

## Reproduction and stage context

| Column | Type | Meaning |
|---|---|---|
| `generation_sql`, `generation_sql_source` | `VARCHAR` | Input SQL and provenance, either `recorded_ddl` or `reconstructed`. |
| `generation_parameters_json` | `VARCHAR` | Input recipe, sizes, layout or generator options, depending on the study. `in_memory` identifies resident synthetic inputs. |
| `data_seed`, `schedule_seed` | `INTEGER` | Synthetic data seed and run-order randomisation seed. |
| `warmup_wall_time_ms`, `warmup_cpu_time_ms` | `DOUBLE` | Elapsed and CPU milliseconds for the recorded warm-up before this stage. |
| `duckdb_settings_json` | `VARCHAR` | Available query settings, including per-worker configuration where captured. |
| `cpu_topology_json` | `VARCHAR` | Array of Linux `[logical CPU, core, socket, NUMA node]` tuples. |
| `reference_sha256`, `reference_hash_source` | `VARCHAR` | Expected result SHA-256 in hexadecimal and provenance, `recorded` or `derived`. |
| `os_platform`, `kernel_version` | `VARCHAR` | Recorded platform string and Linux kernel release. |
| `stage_start_epoch_s`, `stage_end_epoch_s` | `DOUBLE` | Stage boundaries in fractional Unix seconds. Use DuckDB `to_timestamp()` to display. |

## Sampling coverage

| Column | Type | Meaning |
|---|---|---|
| `rss_samples`, `sampled_peak_rss_bytes` | `INTEGER`, `BIGINT` | Number of in-stage process-tree samples with RSS and largest observed byte count. |
| `local_disk_count`, `disk_intervals`, `disk_covered_ms` | `INTEGER`, `INTEGER`, `DOUBLE` | Physical instance-store device count, usable interval count and total interval duration in milliseconds. |
| `sampled_disk_read_bytes_per_s`, `sampled_disk_write_bytes_per_s` | `DOUBLE` | Time-weighted mean local device read and write rates in bytes per second. |
| `sampled_peak_disk_read_bytes_per_s`, `sampled_peak_disk_write_bytes_per_s` | `DOUBLE` | Peak combined read and write rates across complete intervals in bytes per second. |
