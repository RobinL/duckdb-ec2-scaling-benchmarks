# Comparing three 64-vCPU EC2 instances

The AMD `m8a.16xlarge` had the lowest median time on **35 of 37 queries**. The Intel `m8id.16xlarge` was fastest on TPC-H Q2 and the Graviton4 `m8gd.16xlarge` on the synthetic date filter. Each median uses four warm calls on one host. [Run the comparisons in DuckDB](../examples/default_comparison.sql).

| Instance | Physical cores visible to Linux | Database and temporary storage | 22 SF100 queries | 15 synthetic queries |
|---|---:|---|---:|---:|
| AMD `m8a.16xlarge` | 64 | Root EBS volume | 3.294 s | 21.465 s |
| Graviton4 `m8gd.16xlarge` | 64 | Two local NVMe drives in RAID 0 | 4.347 s | 27.438 s |
| Intel `m8id.16xlarge` | 32 | One local NVMe drive | 5.262 s | 39.670 s |

Each time is the **sum of the individual query medians**. The worker warmed each query before measuring it. These totals therefore differ in meaning from the earlier `arch_tpch` timings of complete rounds. The experiments also used different hardware, DuckDB builds and placement policies.

All three machines exposed 64 logical CPUs and one NUMA node. The Intel instance exposed two hardware threads per core. The other two exposed one. Storage, CPU models, memory and machine-level effects can all influence these results. The comparison measures whole instance configurations and cannot isolate a processor or hyperthreading effect. All 111 diagnostic profiles reported zero bytes spilled. Reading a database can still involve storage I/O.

## How to use the measurements

[Run the recorded query order locally](../benchmarks/README.md#matched-64-vcpu-comparison) using small inputs or the original sizes.

Select `experiment = 'default_comparison'`. The `workload` column distinguishes two series, both using DuckDB 2.0.1 at 64 threads. Each host built its own inputs with 64 generation threads.

* **TPC-H** used the DuckDB extension at scale factor 100. Each host used automatic thread pinning and its default memory limit (197.6–198.1 GiB). The worker generated references, collected plain plans and validated the query results. The 22 reference hashes agreed across hosts.
* **Synthetic** used 1.6 billion sales and 1.6 billion string pairs, generated with seed 20261221. The worker set `pin_threads = 'on'` and a 200 GB memory limit (186.2 GiB). The Jaro-Winkler query reads the pairs. Its floating-point sum passed the relative tolerance of 1e-9 across hosts even though the exact hashes differ.
* Each workload ran two shuffled passes with the same schedule across hosts. The shuffle seeds were 20261218 for TPC-H and 20261221 for synthetic queries. A fresh read-only connection per pass ran one warm-up and two timed calls for each query. Use `pass_number` and `sample_number` to identify the four calls and `execution_order` to reconstruct the stages.
* Profiling ran separately after each workload, with a fresh connection per query. Count each `profile_id` once. TPC-H also has a plain EXPLAIN for each timing stage. Short stages can fall between monitoring samples. The local device metrics exclude EBS.
* `extra_parameters.storage` describes the database and temporary storage. `extra_metrics.generation_seconds` repeats the build time for the host and workload. `extra_metrics.total_bytes_spilled` comes from the separate profile.

## Historical cost comparison

The saved estimates put AMD lowest for on-demand compute on 36 queries and Graviton4 lowest for Spot compute on 36. The exceptions were the date filter for on-demand and grouping by account for Spot. These rankings depend on the prices used in the original comparison.

`extra_metrics.cost_per_1000_usd` holds the reported `on_demand` and `spot` estimates for 1,000 back-to-back calls at the query median. Each repeats on all four observations. Use one value per host and query. These estimates exclude storage, startup, generation and idle time. They are historical scenarios. The launch cost column `hourly_cost_usd` remains null because this campaign has no recorded all-in hourly launch estimate.

The original [timings](../data/default_comparison/timings.csv), [build statistics](../data/default_comparison/generation.csv) and [comparison with costs](../data/default_comparison/comparison.csv) summarise the same measurements. The CSVs use numeric TPC-H query IDs, so `2` corresponds to `tpch_q02` in Parquet.

These are unaudited research measurements and are not comparable to official TPC Benchmark Results.
