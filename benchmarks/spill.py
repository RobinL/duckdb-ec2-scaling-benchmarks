"""Replay the spill study locally, with a fresh process for every stage."""

import argparse
import hashlib
import json
import random
import resource
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
QUERIES = (
    "sum",
    "group_customer",
    "distinct_customer",
    "join_customer",
    "sort",
    "window",
    "group_wide",
    "join_wide",
)
SEED = 20261221
EBS_QUERIES = ("sum", "group_wide", "window", "sort")
VERSION = ["v2.0.1", "8d78114e90"]


def check_profile(q, profile, rows=None):
    q = q.removeprefix("native_")

    def visit(nodes):
        for node in nodes:
            kind = node.get("type", node.get("operator_type"))
            if rows is not None and kind in ("ORDER_BY", "WINDOW"):
                actual = node.get("intermediate_rows", node.get("operator_cardinality"))
                if actual != rows:
                    raise ValueError((q, kind, actual, rows))
            yield kind
            yield from visit(node.get("children", []))

    ops = set(visit(profile.get("operator", profile.get("children", []))))
    required = {"EXPLAIN_ANALYZE", "TABLE_SCAN"}
    if q.startswith("join_"):
        required.add("HASH_JOIN")
    if q == "sort":
        required.add("ORDER_BY")
    if q == "window":
        required.add("WINDOW")
    if q.startswith("group_") and not any("GROUP_BY" in op for op in ops):
        raise ValueError((q, ops))
    if not required <= ops or "TOP_N" in ops:
        raise ValueError((q, ops))
    return sorted(ops)


def io_counts():
    p = Path("/proc/self/io")
    if not p.exists():
        return {}
    return {
        k: int(v)
        for k, v in (s.split(":") for s in p.read_text().splitlines())
        if k in {"read_bytes", "write_bytes", "cancelled_write_bytes", "rchar", "wchar"}
    }


def execute(path, temp, cell):
    import duckdb

    q, n, t = cell["query"], cell["rows"], cell["threads"]
    sql = cell.pop("sql")
    with duckdb.connect(
        str(path), read_only=True, config={"temp_directory": str(temp), "threads": t}
    ) as db:
        version = list(db.execute("FROM pragma_version()").fetchone()[:2])
        if version != VERSION:
            raise ValueError(version)
        memory, pin, actual, folder = (
            db.execute("""SELECT current_setting('memory_limit'),
            current_setting('pin_threads'),current_setting('threads'),current_setting('temp_directory')""").fetchone()
        )
        assert actual == t and Path(folder).resolve() == Path(temp).resolve()
        result = dict(memory_limit=memory, pin_threads=pin, version=version, **cell)

        def run(statement):
            before = io_counts()
            start = time.time()
            cpu = time.process_time()
            tic = time.perf_counter()
            answer = db.execute(statement).fetchone()
            wall = time.perf_counter() - tic
            cpu = time.process_time() - cpu
            end = time.time()
            after = io_counts()
            return answer, {
                "start": start,
                "end": end,
                "seconds": wall,
                "cpu": cpu,
                "io": {k: after[k] - v for k, v in before.items()},
            }

        try:
            if cell["block"] in (0, 3):
                result["explain"] = json.loads(
                    db.execute("EXPLAIN (FORMAT JSON) " + sql).fetchone()[1]
                )
                answer, m = run("EXPLAIN (ANALYZE, FORMAT JSON) " + sql)
                profile = json.loads(answer[1])
                result.update(
                    profile=profile,
                    operators=check_profile(q, profile, n),
                    diagnostic=m,
                )
                assert "total_bytes_spilled" in profile["system"]
            else:
                answer, warm = run(sql)
                if q.startswith("join_") or q in ("window", "sort"):
                    assert answer[0] == n
                if q.startswith("group_"):
                    assert answer[0] == min(
                        100_000_000, n if n >= 100_000_000 else max(1, n // 4)
                    )
                if q == "distinct_customer":
                    assert answer[0] == (
                        100_000_000 if n >= 100_000_000 else max(1, n // 4)
                    )
                samples = []
                for _ in range(2):
                    a, m = run(sql)
                    if a != answer:
                        raise ValueError(f"Answer changed {answer} {a}")
                    samples.append(m)
                result.update(answer=answer, warmup=warm, samples=samples)
            result["status"] = "passed"
        except duckdb.OutOfMemoryException as exc:
            result.update(status="oom", error=str(exc)[:800])
        result["process_peak_rss_kib"] = resource.getrusage(
            resource.RUSAGE_SELF
        ).ru_maxrss
        if sys.platform == "darwin":
            result["process_peak_rss_kib"] //= 1024
        return result


def child(path, temp, cell):
    with tempfile.TemporaryDirectory(dir=temp) as scratch:
        try:
            p = subprocess.run(
                [
                    sys.executable,
                    str(Path(__file__).resolve()),
                    "--child",
                    str(path),
                    scratch,
                    json.dumps(cell),
                ],
                check=False,
                capture_output=True,
                text=True,
                timeout=1200,
            )
        except subprocess.TimeoutExpired:
            return dict(**cell, status="timeout")
        if p.returncode == -9:
            return dict(**cell, status="killed")
        if p.returncode:
            raise RuntimeError(p.stderr[-2000:])
        return json.loads(p.stdout)


def key(c):
    return "{rows}-{medium}-{query}-{threads}-{block}".format(**c)


def inputs(path):
    import duckdb

    digest, name = (ROOT / "data/SHA256SUMS").read_text().split()
    snapshot = ROOT / "data/duckdb_benchmarks.parquet"
    if (
        name != "data/duckdb_benchmarks.parquet"
        or hashlib.sha256(snapshot.read_bytes()).hexdigest() != digest
    ):
        raise ValueError("Check the Parquet file and manifest")
    with duckdb.connect() as db:
        rows = db.execute(
            """
            SELECT DISTINCT query_id, query_sql FROM read_parquet(?)
            WHERE experiment = 'spill'
        """,
            [str(snapshot)],
        ).fetchall()
    sql = dict(rows)
    if len(rows) != len(QUERIES) or set(sql) != set(QUERIES):
        raise ValueError("Unexpected spill query set")
    with duckdb.connect(str(path), read_only=True) as db:
        recipe, count = db.execute(
            "SELECT recipe, sales_rows FROM generation"
        ).fetchone()
    recipe = json.loads(recipe)
    if count != recipe["rows"] or recipe["pairs"]:
        raise ValueError("Use a completed synthetic.py --no-pairs database")
    return sql, recipe


def schedule(n, threads, selected, gp3):
    pairs = [("nvme", q, t) for q in QUERIES if q in selected for t in sorted(threads)]
    if gp3:
        pairs += [("gp3", q, max(threads)) for q in EBS_QUERIES if q in selected]
    rng = random.Random(SEED + n)
    rng.shuffle(pairs)
    for block in (1, 2, 3):
        for medium, q, t in pairs:
            yield {
                "rows": n,
                "medium": medium,
                "query": q,
                "threads": t,
                "block": block,
            }
        if block == 1:
            pairs.reverse()
        else:
            rng.shuffle(pairs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--threads", type=int, nargs="+", required=True)
    parser.add_argument("--queries", choices=QUERIES, nargs="+", default=QUERIES)
    parser.add_argument("--nvme-temp", type=Path, required=True)
    parser.add_argument(
        "--gp3-temp", type=Path, help="Optional second temporary filesystem"
    )
    args = parser.parse_args()
    if min(args.threads) < 1 or len(set(args.threads)) != len(args.threads):
        parser.error("Supply distinct positive thread counts")
    sql, recipe = inputs(args.database)
    dirs = {"nvme": args.nvme_temp}
    if args.gp3_temp:
        if recipe["rows"] > 200_000_000 or not set(args.queries).intersection(
            EBS_QUERIES
        ):
            parser.error(
                "The gp3 subset covers sum, group_wide, window and sort up to 200M rows"
            )
        dirs["gp3"] = args.gp3_temp
    for folder in dirs.values():
        folder.mkdir(parents=True, exist_ok=True)
    if args.gp3_temp and args.gp3_temp.stat().st_dev == args.nvme_temp.stat().st_dev:
        parser.error("The two temporary directories must use different filesystems")
    order = list(schedule(recipe["rows"], args.threads, args.queries, args.gp3_temp))
    args.output.mkdir(parents=True, exist_ok=False)
    settings = {
        "recipe": recipe,
        "temp_directories": {k: str(p.resolve()) for k, p in dirs.items()},
        "schedule": order,
        "sql": sql,
    }
    (args.output / "settings.json").write_text(json.dumps(settings, indent=2))
    answers = {}
    for cell in order:
        q = cell["query"]
        print(key(cell), flush=True)
        record = child(args.database, dirs[cell["medium"]], dict(cell, sql=sql[q]))
        (args.output / (key(cell) + ".json")).write_text(json.dumps(record, indent=2))
        if record["status"] != "passed":
            raise RuntimeError(f"{key(cell)} failed with {record['status']}")
        if (
            cell["block"] != 3
            and answers.setdefault(q, record["answer"]) != record["answer"]
        ):
            raise ValueError(f"Inconsistent answer for {q}")
    print(f"Completed {len(order)} stages")


if __name__ == "__main__":
    if sys.argv[1:2] == ["--child"]:
        print(
            json.dumps(
                execute(Path(sys.argv[2]), Path(sys.argv[3]), json.loads(sys.argv[4]))
            )
        )
    elif not __debug__:
        raise RuntimeError("The measurement checks require assertions")
    else:
        main()
