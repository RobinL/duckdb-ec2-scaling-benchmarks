# What the data can tell you

## Comparing runs

* Within a campaign, match the query, build, input, storage format, machine and execution settings before comparing thread counts. The thread setting is per process. A 32-thread query on a 384-vCPU host and one on a 32-vCPU host need not encounter the same resource constraints.
* The measurements describe the machines and runs sampled here. Many configurations share a host. Do not interpret four timed calls as four independent EC2 launches. A minimum across thread counts can be sensitive to noise. Look at the individual samples and their order.
* A warm-up before a timed pair can affect both calls. A warm-up is not a controlled cold-cache measurement. These are end-to-end query calls with results fetched, except where the stage measures a batch, diagnostic, generation or throughput window.
* The synthetic input sizes vary from 100 million to 16 billion rows in the main series. At the smallest size each customer occurs exactly once. At larger sizes repeated customer keys change the grouping and window workloads.
* Historical launch estimates include the root volume where available. A time multiplied by an hourly rate estimates a share of a continuously busy machine. It excludes idle time, provisioning, data generation and transfer costs.

## Matched 64-vCPU comparison

The [three general-purpose hosts](default_comparison.md) differ in physical cores, storage and processor architecture. The TPC-H and synthetic workloads use different settings. Compare like queries across hosts and count each diagnostic once. Costs use the historical compute scenarios in the accompanying CSV and exclude storage charges.

## Disk spilling

Only 24 configurations have a matched gp3 comparison. All input databases stayed on local NVMe. The gp3 root volume also served the operating system. [Spill counters](spill.md) come from separate diagnostic calls, so a positive value cannot establish how many bytes a particular timed call wrote. The Linux process counters include other I/O.

## Architecture studies

The [controlled placement experiments](architecture.md) use one allocation per run. Changing the CPU set can also affect where Linux allocates memory. The forced placement study is separate. Comparing processor families at equal vCPU counts can change the physical core count. In the synthetic fleet, the scan and small join use different input sizes on smaller and larger hosts. Compare only like inputs.

## Coverage

The scope is locally collected EC2 stages and reviewed campaigns. Local smoke tests, previews, duplicate live snapshots, unsaved attempts and failed launches are omitted. The recovered 10-billion-row gradient study spans two runs. Its first 197 stages retain the original run ID. Their separate diagnostics, where available, came from the replacement machine with the same configuration. The checkpoint lacks plain plans. The configured 512 GB limit is displayed as 476.8 GiB.

The main TPC-H version series includes just one build at scale factor 10,000. Some queries can admit multiple valid orders or selections at a tied limit. A hash mismatch alone cannot resolve that case. These experiments use the DuckDB TPC-H extension for research. They are not audited TPC results and **are not comparable to official TPC Benchmark Results**.

## Reproduction

The [local scripts](../benchmarks/README.md) cover the native synthetic and TPC-H single-query workloads. The Parquet file also includes SQL and settings for other campaigns. Exact repetition of multi-process orchestration, placement and system tracing requires more than running the SQL. The private deployment environment, raw host logs and input database files are outside this repository.

See [methodology](methodology.md) for the profile, validation and monitoring conventions. An absent measurement is null. An observed zero is a measurement.
