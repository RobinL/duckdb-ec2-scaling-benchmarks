# CPU placement and processor comparisons

DuckDB 2.0.0 ran the same 22 TPC-H SF100 queries on an Intel `r8id.96xlarge` in **3.61 seconds** with 96 physical cores on one socket and **4.74 seconds** with 96 physical cores on two sockets. Both cases used 96 threads and three NUMA nodes. Moving one group of 32 cores to the other socket increased median time by **31%**. The one-socket configuration was faster in all five rounds. With all 384 hardware threads active, the median was 6.69 seconds.

[Run the comparisons in DuckDB](../examples/architecture.sql). Each TPC-H total is the sum of 22 warm query times within one round. The table reports the median of those five totals. These unaudited measurements are not comparable to official TPC Benchmark Results.

| Intel CPU placement | Mode | Physical cores used | DuckDB threads | NUMA nodes used | Median seconds |
|---|---|---:|---:|---|---:|
| One socket | C | 64 | 64 | 0, 1 | 4.03 |
| Two sockets | D | 64 | 64 | 0, 3 | 5.07 |
| One socket | E | 96 | 96 | 0, 1, 2 | 3.61 |
| Two sockets | F | 96 | 96 | 0, 1, 3 | 4.74 |
| Two sockets, 16 cores per node | G | 96 | 96 | 0–5 | 4.86 |
| One socket, two threads per core | H | 96 | 192 | 0, 1, 2 | 4.27 |
| Two sockets, two threads per core | I | 96 | 192 | 0, 1, 3 | 5.39 |
| Two sockets, one thread per core | J | 192 | 192 | 0–5 | 5.59 |
| Two sockets, two threads per core | K | 192 | 384 | 0–5 | 6.69 |

## Read the placements

The Intel machine exposed three NUMA nodes per socket, 32 physical cores per node and two logical CPUs per core. Linux numbered the nodes 0–2 on one socket and 3–5 on the other. The worker pinned each background thread to a separate logical CPU and assigned the calling thread the remaining CPU. The worker checked affinity before and after timing. Setting only the DuckDB thread count does not reproduce a placement.

* **Host versus query.** `vcpus`, `physical_cores` and `numa_nodes` describe the whole host. Read `cpu_mask`, `active_cores`, `active_nodes`, `active_sockets` and `threads_per_core` from `extra_parameters` for the query. The mask lists Linux CPU IDs. The node and socket fields are arrays of IDs.
* **Numeric modes** select that many CPUs round-robin across nodes, using physical cores before their siblings. On the large Intel TPC-H run, mode `96` and G used the same mask in separate trials. Keep them separate when reproducing medians. The 192- and 384-thread points there are J and K.
* **Additional synthetic modes** in `arch_placement` include A and B (32 cores on node 0, one or two threads per core), L and M (16 cores on each of nodes 0 and 1, one or two threads per core), C2 (nodes 3 and 4) and D2 (nodes 1 and 4). Compare L with M and C to distinguish adding sibling threads from adding physical cores. C2 and D2 each use 32 physical cores per node.
* **Earlier SMT study.** In `smt`, A uses 32 physical cores, B uses both hardware threads on the same cores and C uses 64 physical cores. The 64-vCPU host supports only A and B. On the 128-vCPU host each configuration spans two nodes evenly. These letters are local to this study.

## What was measured

The 19 runs add 7,288 individual query observations. All use DuckDB 2.0.0 (d54cbbe3df). The 18 calibration observations have `included_in_analysis = false`. Each main configuration ran in five shuffled rounds on one allocation per run. Repetitions on one allocation do not establish variation between hosts.

| Experiment | Runs | Observations | Design |
|---|---:|---:|---|
| `smt` | 2 | 125 | Five 100-million-row queries on uncompressed native tables. Fresh read-only connection and warm-up for each trial. |
| `arch_fleet` | 7 | 1,620 | Intel R8id, AMD R8a and Graviton4 R8g. Compare equal vCPU counts separately from equal physical core counts. |
| `arch_placement` | 1 | 675 | Fifteen pinned configurations on the same 384-vCPU Intel host. |
| `arch_remote` | 1 | 120 | CPUs on node 0 or 3, with memory bound to each of the six nodes in turn. |
| `arch_tpch` | 7 | 4,730 | 215 complete suites, each containing Q1 through Q22. |
| `arch_pilot` | 1 | 18 | Single calibration pass on Graviton4, excluded from analysis. |

### Synthetic inputs

The `arch_*` synthetic studies built in-memory tables. For each input the worker reused the same tables between CPU placements, warmed each query and mode in round one, and timed one execution per round. Generation and warm-ups are outside the timed calls. Grouping and joining use integer keys.

| Workload | Rows | What changes |
|---|---:|---|
| `control` | 100 million | 10 million distinct keys |
| `fixed` | 1 billion | 10 million distinct keys |
| `scaled` | 1 billion | 100 million distinct keys |
| `stream` | 1 or 8 billion | Sum and join to a 1,000-row table. Check `input_rows` before comparing hosts. |
| `strings` | 1 billion | Jaro–Winkler on 10 million pairs of 12-character strings repeated 100 times |

The first fleet runs on 64- and 128-vCPU instances and the pilot used 8 billion rows for `stream`. Subsequent large hosts and the placement study used 1 billion. `generation_sql` records the actual input statements. The `keys` field in `extra_parameters` gives the lookup or grouping cardinality where applicable. `extra_metrics.answer_sha256` is the hash of the Python string representation of the timed answer. The worker compared answers within a run, using relative tolerance 1e-8 for Jaro–Winkler. Its floating-point hashes can differ. The earlier `smt` study uses the field-guide reference convention.

### TPC-H stages

The worker generated a persistent native SF100 database with DuckDB's tpch extension, then opened a fresh read-only connection per placement and round. It ran the 22 queries in order to warm the database and repeated the sequence for timing, including fetching each result. All timed results matched the recorded hashes for their query across the seven hosts.

In `arch_tpch`, a stage is one timed suite. **Keep all 22 rows to calculate the total.** `sample_number` is the query position, `pass_number` is the round and `wall_time_ms` is the individual call. Stage timestamps, memory readings and `extra_metrics` repeat across the rows. The latter contains `suite_seconds`, `suite_cpu_seconds` and `suite_warmup_seconds`. Per-query CPU and warm-up times are unavailable. No table cardinalities were saved for this study. Group by run, mode and stage before comparing suite totals.

### Memory placement and interpretation

In `arch_remote`, mode `0to3` means 32 physical cores on node 0 with allocations bound to node 3 using numactl. The worker built a fresh billion-row input in a separate process per CPU and memory pair. It checked that over 95% of the counted pages were on the requested node. The placement order uses `schedule_seed` and the query order within a pair uses `extra_parameters.case_seed`. The requested memory node is `extra_parameters.memory_node`. The other studies used the default memory policy.

In the architecture studies, `extra_metrics.anon_pages_by_node` records post-query or post-suite resident page counts from Linux numa_maps entries containing anonymous pages. These snapshots cannot measure remote memory traffic. The binding experiment estimates the effect of forced placement. It cannot partition the TPC-H slowdown between memory access, cache coherence and synchronisation. Results depend on workload, build and host topology. Missing launch rates remain null.

[Linux worker and run settings](../benchmarks/placement/README.md) · [Data dictionary](data_dictionary.md)
