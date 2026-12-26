# Repeat the CPU placement experiments

For the measurements and an explanation of the mode letters, see [CPU placement and processor comparisons](../../docs/architecture.md). To analyse the saved results without generating input data, run [the SQL examples](../../examples/architecture.sql) from the repository root.

## Preview

List the 19 recorded cases or inspect the settings for a single case. Both commands work with the analysis environment and only read the case list.

```sh
python benchmarks/placement/run.py
python benchmarks/placement/run.py ti384
```

[The case list](cases.json) links each preset to its original run ID. The letters i, a and g indicate Intel, AMD and Graviton. The number is the host vCPU count. A leading t selects the warm SF100 suite. The other named cases cover controlled placements, memory binding, SMT and the excluded calibration pilot.

## Execute on a matching host

These workers generate full-size inputs and can use hundreds of GiB of RAM. Some presets generate eight billion rows. Use a suitable Linux host, a fresh output directory, Python 3.12 and a separate environment with **duckdb==2.0.0**. The original engine commit was d54cbbe3df. The analysis environment pins a different release. The launcher checks the Linux CPU map against the saved run before creating data. It requires access to all CPUs, lscpu, procfs and permission to set thread affinity. The remote-memory case also needs numactl and memory binding permissions. SF100 installs the DuckDB tpch extension and needs network access and space for the database.

For example, on a matching 384-vCPU Intel machine with enough scratch space, run the SF100 placement study using the following command.

```sh
python benchmarks/placement/run.py ti384 --output local/ti384 --execute
```

The launcher runs locally on the current machine. It does not provision or shut down EC2 instances. The output includes the case settings and, inside `work/`, the measured stages, setup and validation result. Input databases and spill files can remain after completion. The Linux workers use the original measurement loops with configuration read from the preset, including the two different scan sizes. The SMT worker retains the original field-guide source with the size and SMT settings selected. The EC2 orchestrator, deployment configuration and host monitoring are outside this replay.

The TPC-H measurements use DuckDB's extension and are unaudited. They are not comparable to official TPC Benchmark Results. [TPC terms](../../licenses/TPC.txt)
