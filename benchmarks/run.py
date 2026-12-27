"""Time native queries from the research snapshot against a local read-only database."""

import argparse
import csv
import hashlib
import json
import math
import random
import time
from pathlib import Path

import duckdb

DATA = Path(__file__).resolve().parents[1] / "data"
SERIES = {"synthetic": "synthetic_scaling", "tpch": "tpch_versions"}


def statements(workload, matched=False):
    """Load only the fixed query set from the bundled, checksummed dataset."""
    path = DATA / "duckdb_benchmarks.parquet"
    if (
        hashlib.sha256(path.read_bytes()).hexdigest()
        != (DATA / "SHA256SUMS").read_text().split()[0]
    ):
        raise ValueError("Benchmark snapshot differs from the manifest")
    with duckdb.connect() as db:
        rows = db.execute(
            """SELECT DISTINCT query_id, query_sql FROM read_parquet(?)
               WHERE experiment = ? AND workload = ? AND included_in_analysis
               ORDER BY query_id""",
            [
                str(path),
                "default_comparison" if matched else SERIES[workload],
                workload,
            ],
        ).fetchall()
    queries = dict(rows)
    if not queries or len(queries) != len(rows):
        raise ValueError("Expected one SQL statement per query ID")
    return queries


def matched_passes(workload, threads, queries):
    """Read the two orders shared by all three EC2 workers."""
    with duckdb.connect() as db:
        rows = db.execute(
            """
            SELECT DISTINCT pass_number, execution_order, query_id
            FROM read_parquet(?) WHERE experiment = 'default_comparison'
              AND workload = ? AND included_in_analysis
            ORDER BY execution_order
        """,
            [str(DATA / "duckdb_benchmarks.parquet"), workload],
        ).fetchall()
    passes = {}
    for block, _, q in rows:
        passes.setdefault(block, []).append((threads, q))
    if set(passes) != {1, 2} or any(
        sorted(q for _, q in cases) != sorted(queries) for cases in passes.values()
    ):
        raise ValueError("Incomplete comparison schedule")
    return passes


def measure(db, sql):
    cpu = time.process_time_ns()
    start = time.perf_counter_ns()
    result = db.execute(sql).fetchall()
    elapsed = time.perf_counter_ns() - start
    used = time.process_time_ns() - cpu
    return result, elapsed / 1e6, used / 1e6


def matches(actual, expected):
    if len(actual) != len(expected):
        return False
    for row, ref in zip(actual, expected, strict=True):
        for x, y in zip(row, ref, strict=True):
            if isinstance(x, float) and isinstance(y, float):
                if not math.isclose(x, y, rel_tol=1e-9, abs_tol=1e-10):
                    return False
            elif x != y:
                return False
    return True


def run(args, queries):
    cases = [(t, q) for t in args.threads for q in queries]
    seed = (
        args.seed
        if args.seed is not None
        else (20261221 if args.workload == "synthetic" else 20261218)
    )
    rng = random.Random(seed)
    recorded = (
        matched_passes(args.workload, args.threads[0], queries)
        if args.default_comparison
        else None
    )
    config = {"threads": args.threads[0]}
    if args.memory_limit:
        config["memory_limit"] = args.memory_limit
    if args.pin_threads:
        config["pin_threads"] = args.pin_threads
    if not args.database.is_file():
        raise FileNotFoundError(args.database)
    args.output.mkdir(parents=True, exist_ok=False)
    reference = {}
    with (args.output / "timings.csv").open("x", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(
            [
                "duckdb_version",
                "duckdb_commit",
                "workload",
                "query_id",
                "threads",
                "pass_number",
                "sample_number",
                "warmup_wall_time_ms",
                "warmup_cpu_time_ms",
                "wall_time_ms",
                "cpu_time_ms",
                "result_rows",
            ]
        )
        for block in range(1, args.passes + 1):
            if recorded:
                order = recorded[block]
            else:
                order = cases.copy()
                rng.shuffle(order)
            with duckdb.connect(
                str(args.database), read_only=True, config=config
            ) as db:
                version, commit, *_ = db.execute("FROM pragma_version()").fetchone()
                if block == 1:
                    settings = db.execute(
                        "SELECT current_setting('memory_limit'), current_setting('pin_threads')"
                    ).fetchone()
                    metadata = {
                        "version": version,
                        "commit": commit,
                        "workload": args.workload,
                        "threads": args.threads,
                        "queries": list(queries),
                        "schedule_seed": seed,
                        "passes": args.passes,
                        "repeats": args.repeats,
                        "memory_limit": settings[0],
                        "pin_threads": settings[1],
                    }
                    if recorded:
                        metadata["experiment"] = "default_comparison"
                        metadata["timing_order"] = recorded
                    (args.output / "settings.json").write_text(
                        json.dumps(metadata, indent=2) + "\n"
                    )
                for threads, q in order:
                    db.execute(f"SET threads={threads}")
                    if recorded and args.workload == "tpch":
                        db.execute("EXPLAIN (FORMAT JSON) " + queries[q]).fetchall()
                    warm, warm_ms, warm_cpu = measure(db, queries[q])
                    samples = [measure(db, queries[q]) for _ in range(args.repeats)]
                    expected = reference.setdefault(q, warm)
                    if not matches(warm, expected) or any(
                        not matches(r, expected) for r, _, _ in samples
                    ):
                        raise ValueError(
                            f"Result changed for {q}, pass {block}, threads {threads}"
                        )
                    for i, (result, elapsed, cpu) in enumerate(samples, 1):
                        writer.writerow(
                            [
                                version,
                                commit,
                                args.workload,
                                q,
                                threads,
                                block,
                                i,
                                warm_ms,
                                warm_cpu,
                                elapsed,
                                cpu,
                                len(result),
                            ]
                        )
            stream.flush()
    if args.profiles:
        folder = args.output / "profiles"
        folder.mkdir()
        for threads, q in cases:
            with duckdb.connect(
                str(args.database),
                read_only=True,
                config={**config, "threads": threads},
            ) as db:
                profile = db.execute(
                    "EXPLAIN (ANALYZE, FORMAT JSON) " + queries[q]
                ).fetchone()[1]
                json.loads(profile)
                (folder / f"{q}-{threads}.json").write_text(profile + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workload", choices=SERIES)
    parser.add_argument("database", type=Path)
    parser.add_argument(
        "--output", type=Path, required=True, help="New output directory"
    )
    parser.add_argument("--threads", nargs="+", type=int, default=[1, 2])
    parser.add_argument(
        "--queries", nargs="+", help="Query IDs. By default run the whole series."
    )
    parser.add_argument("--passes", type=int, default=2)
    parser.add_argument("--repeats", type=int, default=2)
    parser.add_argument("--seed", type=int)
    parser.add_argument("--memory-limit")
    parser.add_argument("--pin-threads", choices=["on", "off", "auto"])
    parser.add_argument(
        "--profiles",
        action="store_true",
        help="Run a separate profile pass after all timings",
    )
    parser.add_argument(
        "--default-comparison",
        action="store_true",
        help="Use the matched EC2 timing order and settings with one thread count.",
    )
    args = parser.parse_args()
    if min(*args.threads, args.passes, args.repeats) < 1 or len(
        set(args.threads)
    ) != len(args.threads):
        parser.error(
            "Use distinct positive thread counts and positive pass and repeat counts"
        )
    if args.default_comparison:
        if (
            len(args.threads) != 1
            or args.queries
            or args.seed is not None
            or args.passes != 2
            or args.repeats != 2
        ):
            parser.error(
                "Use one --threads value and the original two passes, two repeats, seed and query set"
            )
        args.profiles = True
        if args.workload == "synthetic":
            args.memory_limit = args.memory_limit or "200GB"
            args.pin_threads = args.pin_threads or "on"
    queries = statements(args.workload, args.default_comparison)
    if args.queries:
        if set(args.queries) - queries.keys():
            parser.error("Available IDs are " + ", ".join(queries))
        queries = {q: queries[q] for q in args.queries}
    run(args, queries)


if __name__ == "__main__":
    main()
