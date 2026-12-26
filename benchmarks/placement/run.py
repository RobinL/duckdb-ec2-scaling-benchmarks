"""Preview or repeat one recorded placement study on a matching Linux host."""

import argparse
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import duckdb

HERE = Path(__file__).resolve().parent


def main():
    cases = json.loads((HERE / "cases.json").read_text())
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", nargs="?", choices=sorted(cases))
    parser.add_argument("--output", type=Path, help="Fresh directory for database, scratch and measurements")
    parser.add_argument(
        "--execute", action="store_true", help="Generate full-sized inputs and run on this host"
    )
    args = parser.parse_args()
    if not args.case:
        if args.execute:
            parser.error("Choose a case to execute")
        for key, row in sorted(cases.items()):
            print(key, row["host"], row["experiment"], row["run_id"])
        return
    case = cases[args.case]
    print(json.dumps(case, indent=2), flush=True)
    if not args.execute:
        return
    if not args.output or not __debug__ or sys.platform != "linux" or duckdb.__version__ != "2.0.0":
        parser.error("Execution requires Linux, DuckDB 2.0.0, assertions enabled and --output")
    if case["experiment"] == "arch_remote" and not shutil.which("numactl"):
        parser.error("Install numactl to bind memory")
    topology = [
        list(map(int, line.split(",")))
        for line in subprocess.check_output(["lscpu", "-p=CPU,CORE,SOCKET,NODE"], text=True).splitlines()
        if not line.startswith("#")
    ]
    snapshot = HERE.parents[1] / "data/duckdb_benchmarks.parquet"
    with duckdb.connect() as db:
        expected = db.execute(
            "SELECT DISTINCT cpu_topology_json FROM read_parquet(?) WHERE run_id=?",
            [str(snapshot), case["run_id"]],
        ).fetchall()
    if (
        len(expected) != 1
        or topology != json.loads(expected[0][0])
        or os.sched_getaffinity(0) != {cpu[0] for cpu in topology}
    ):
        parser.error("The Linux CPU map or allowed CPUs differ from the recorded host")
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    for subdir in ("work", "output", "spill"):
        (out / subdir).mkdir()
    (out / "settings.json").write_text(json.dumps(case, indent=2))
    worker = "smt.py" if case["experiment"] == "smt" else "architecture.py"
    subprocess.run([sys.executable, str(HERE / worker)], cwd=out, check=True)


if __name__ == "__main__":
    main()
