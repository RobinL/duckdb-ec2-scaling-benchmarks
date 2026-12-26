"""Warm placement experiments. Each SQL query runs on the same resident input across masks."""

import hashlib
import json
import math
import os
import random
import re
import subprocess
import sys
import time
from collections import defaultdict
from pathlib import Path

import duckdb

# run.py creates a new working directory for each replay.
CONFIG = json.loads(Path("settings.json").read_text())["settings"]
WORK_DIR = Path.cwd() / "work"
OUTPUT_DIR = Path.cwd() / "output"
TEMP_DIR = Path.cwd() / "spill"
VCPUS = CONFIG["VCPUS"]
MODE = CONFIG["MODE"]
PASSES = CONFIG["PASSES"]
THREADS = CONFIG["THREADS"]
SCALE = CONFIG["SCALE"]
SEED = CONFIG["SEED"]


def save(name, data):
    path = WORK_DIR / name
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, default=str, allow_nan=False))
    tmp.replace(path)


def masks_for(topology):
    nodes = defaultdict(lambda: defaultdict(list))
    for cpu, core, socket, node in sorted(topology):
        nodes[socket, node][core].append(cpu)
    groups = [list(nodes[key].values()) for key in sorted(nodes)]

    def spread(t):
        # Round-robin nodes, using each core once before its siblings.
        return sorted(
            [
                pair[side]
                for side in (0, 1)
                for i in range(max(map(len, groups)))
                for g in groups
                if i < len(g)
                for pair in [g[i]]
                if side < len(pair)
            ][:t]
        )

    masks = {str(t): spread(t) for t in THREADS}
    if MODE in ("placement", "socket"):
        assert sorted(nodes) == [(i // 3, i) for i in range(6)]
        assert all(len(g) == 32 and all(len(p) == 2 for p in g) for g in groups)
        masks = {}
        for key, ids, count, ht in [
            ("A", [0], 32, False),
            ("B", [0], 32, True),
            ("C", [0, 1], 32, False),
            ("D", [0, 3], 32, False),
            ("E", [0, 1, 2], 32, False),
            ("F", [0, 1, 3], 32, False),
            ("G", range(6), 16, False),
            ("H", [0, 1, 2], 32, True),
            ("I", [0, 1, 3], 32, True),
            ("J", range(6), 32, False),
            ("K", range(6), 32, True),
            ("L", [0, 1], 16, False),
            ("M", [0, 1], 16, True),
            ("C2", [3, 4], 32, False),
            ("D2", [1, 4], 32, False),
        ]:
            masks[key] = sorted(
                cpu for i in ids for pair in groups[i][:count] for cpu in pair[: 2 if ht else 1]
            )
    if MODE == "socket":
        masks = {k: masks[k] for k in ("C", "D", "E", "F", "G", "H", "I", "J", "K")}
        masks.update({str(t): spread(t) for t in THREADS if t not in (192, 384)})
    if MODE == "remote":
        masks = {str(i): sorted(pair[0] for pair in groups[i]) for i in (0, 3)}
    return masks


def pages():
    total = defaultdict(int)
    for line in Path("/proc/self/numa_maps").read_text().splitlines():
        if "anon=" in line:
            for node, n in re.findall(r"N(\d+)=(\d+)", line):
                total[node] += int(n)
    return dict(total)


def tasks():
    return {int(t.name) for t in Path("/proc/self/task").iterdir()}


def check(mask, baseline):
    observed = {}
    for tid in tasks() - baseline:
        try:
            affinity = os.sched_getaffinity(tid)
        except ProcessLookupError:
            continue
        if len(affinity) == 1:
            observed[tid] = next(iter(affinity))
    assert sorted(observed.values()) == mask, (observed, mask)
    return observed


def pin(db, mask):
    db.execute("SET threads=1")
    os.sched_setaffinity(0, mask)
    baseline = tasks() - {os.getpid()}
    db.execute("SET pin_threads='on'")
    db.execute(f"SET threads={len(mask)}")
    os.sched_setaffinity(0, [mask[-1]])
    return baseline, check(mask, baseline)


def synthetic(kind):
    n = 100_000_000 if kind == "control" else 1_000_000_000
    if kind == "strings":
        return [
            "CREATE TABLE base AS SELECT left(md5(i::VARCHAR),12) a,left(md5((i+10000000)::VARCHAR),12) b FROM range(10000000) t(i)",
            "CREATE TABLE words AS SELECT a,b FROM base CROSS JOIN range(100)",
        ], {"jaro": "SELECT sum(jaro_winkler_similarity(a,b)) FROM words"}
    if kind == "stream":
        return [
            "CREATE TABLE base AS SELECT (1+hash(i)%10000)::INT cents, ((i*15485863)%1000)::INT id FROM range(100000000) t(i)",
            f"CREATE TABLE fact AS SELECT * FROM base CROSS JOIN range({CONFIG['STREAM_COPIES']})",
            "CREATE TABLE dim AS SELECT i::INT id,(1+i%31)::INT weight FROM range(1000) t(i)",
        ], {
            "scan": "SELECT sum(cents) FROM fact",
            "small": "SELECT sum(cents*weight) FROM fact JOIN dim USING(id)",
        }
    d = 10_000_000 if kind in ("fixed", "control") else n // 10
    return [
        f"CREATE TABLE fact AS SELECT (1+hash(i)%10000)::INT cents, ((i*15485863)%{d})::INT id FROM range({n}) t(i)",
        f"CREATE TABLE dim AS SELECT i::INT id,(1+(i%1000)%31)::INT weight FROM range({d}) t(i)",
    ], {
        "group": "SELECT count(*),sum(total),max(total) FROM (SELECT id,sum(cents) total FROM fact GROUP BY id)",
        "large": "SELECT sum(cents*weight) FROM fact JOIN dim USING(id)",
    }


def measure(db, q, sql, mode, mask, block, refs, stages):
    baseline, workers = pin(db, mask)
    warm_seconds = None
    for warm in (True, False) if block == 1 else (False,):
        start = time.time()
        cpu = time.process_time()
        t = time.perf_counter()
        answer = db.execute(sql).fetchall()
        seconds = time.perf_counter() - t
        used = time.process_time() - cpu
        if warm:
            warm_seconds = seconds
        ref = refs.setdefault(q, answer)
        if q.endswith("jaro"):
            assert math.isclose(ref[0][0], answer[0][0], rel_tol=1e-8)
        else:
            assert ref == answer, (q, mode, block)
    assert check(mask, baseline) == workers
    name = f"{q}-{mode}-{block}"
    row = dict(
        name=name,
        query=q,
        mode=mode,
        threads=len(mask),
        block=block,
        time=start,
        end=start + seconds,
        seconds=seconds,
        exclusive_seconds=seconds,
        elapsed=seconds,
        cpu_seconds=used,
        warm=warm_seconds,
        status="passed",
        timing_source="measured",
        pages=pages(),
        workers=workers,
        digest=hashlib.sha256(str(answer).encode()).hexdigest(),
    )
    stages.append(row)
    print(name, round(seconds, 4), flush=True)
    save("stages.json", stages)


def tpch(setup, stages, masks, rng):
    # Match the persisted, compressed native tables used for the original SF100 comparison.
    path = OUTPUT_DIR / "sf100.db"
    OUTPUT_DIR.mkdir(exist_ok=True)
    cfg = dict(
        home_directory=str(WORK_DIR),
        extension_directory=str(WORK_DIR / "extensions"),
        temp_directory=str(TEMP_DIR),
        threads=min(64, VCPUS),
        pin_threads="off",
    )
    with duckdb.connect(str(path), config=cfg) as db:
        setup["version"] = db.execute("select * from pragma_version()").fetchone()
        assert setup["version"][:2] == ("v2.0.0", "d54cbbe3df")
        db.execute("INSTALL tpch")
        db.execute("LOAD tpch")
        sql = dict(db.execute("SELECT query_nr, query FROM tpch_queries() ORDER BY query_nr").fetchall())
        assert len(sql) == 22
        setup["sql"] = sql
        print("Building TPC-H", SCALE, flush=True)
        db.execute(f"CALL dbgen(sf={SCALE})")
        db.execute("CHECKPOINT")
        assert db.execute("SELECT count(*) FROM orders").fetchone()[0] == 1_500_000 * SCALE
    refs = {}
    allowed = os.sched_getaffinity(0)
    save("profiles/setup.json", setup)
    for block in range(1, PASSES + 1):
        order = list(masks)
        rng.shuffle(order)
        for mode in order:
            mask = masks[mode]
            os.sched_setaffinity(0, mask)
            with duckdb.connect(str(path), read_only=True, config=dict(cfg, threads=1)) as db:
                baseline, workers = pin(db, mask)
                # Populate a fresh DuckDB buffer pool using this configuration's CPUs.
                for warm in (True, False):
                    total = 0
                    cpu = 0
                    results = {}
                    start = time.time()
                    for q, statement in sql.items():
                        begin = time.process_time()
                        t = time.perf_counter()
                        answer = db.execute(statement).fetchall()
                        elapsed = time.perf_counter() - t
                        cpu += time.process_time() - begin
                        total += elapsed
                        digest = hashlib.sha256(json.dumps(answer, default=str).encode()).hexdigest()
                        assert refs.setdefault(q, digest) == digest, (q, mode, block)
                        results[q] = elapsed
                    if warm:
                        warm_seconds = total
                assert check(mask, baseline) == workers
                row = dict(
                    name=f"tpch-{mode}-{block}",
                    query="tpch",
                    mode=mode,
                    threads=len(mask),
                    block=block,
                    time=start,
                    end=time.time(),
                    seconds=total,
                    exclusive_seconds=total,
                    elapsed=total,
                    cpu_seconds=cpu,
                    warm=warm_seconds,
                    status="passed",
                    timing_source="measured",
                    pages=pages(),
                    workers=workers,
                    queries=results,
                    digest=refs,
                )
                stages.append(row)
                print(row["name"], round(total, 3), flush=True)
                save("stages.json", stages)
            os.sched_setaffinity(0, allowed)


def remote_worker(src, dest):
    setup = json.loads((WORK_DIR / "profiles/setup.json").read_text())
    mask = setup["masks"][src]
    stages = json.loads((WORK_DIR / "stages.json").read_text())
    with duckdb.connect(config=dict(threads=32, pin_threads="off", temp_directory=str(TEMP_DIR))) as db:
        assert db.execute("select * from pragma_version()").fetchone()[:2] == ("v2.0.0", "d54cbbe3df")
        ddl, sql = synthetic("scaled")
        for stmt in ddl:
            db.execute(stmt)
        refs = {}
        rng = random.Random(SEED + int(src) * 10 + int(dest))
        for block in range(1, PASSES + 1):
            for q in rng.sample(list(sql), len(sql)):
                measure(db, "scaled-" + q, sql[q], src + "to" + dest, mask, block, refs, stages)
                counts = stages[-1]["pages"]
                assert counts.get(dest, 0) > 0.95 * sum(counts.values()), counts


def remote(setup, stages, masks, rng):
    setup["sql"]["scaled"] = synthetic("scaled")
    save("profiles/setup.json", setup)
    save("stages.json", [])
    cases = [(src, str(i)) for src in masks for i in range(6)]
    rng.shuffle(cases)
    for src, dest in cases:
        print("CPU node", src, "memory node", dest, flush=True)
        subprocess.run(
            [
                "numactl",
                "--physcpubind=" + ",".join(map(str, masks[src])),
                "--membind=" + dest,
                sys.executable,
                __file__,
                src,
                dest,
            ],
            check=True,
        )
    stages.extend(json.loads((WORK_DIR / "stages.json").read_text()))


def main():
    (WORK_DIR / "profiles").mkdir(exist_ok=True, parents=True)
    os.environ["HOME"] = str(WORK_DIR)
    topology = [
        list(map(int, x.split(",")))
        for x in subprocess.check_output(["lscpu", "-p=CPU,CORE,SOCKET,NODE"], text=True).splitlines()
        if not x.startswith("#")
    ]
    allowed = os.sched_getaffinity(0)
    assert len(allowed) == len(topology) == VCPUS
    assert all(len(mask) == int(k) for k, mask in masks_for(topology).items()) if MODE == "fleet" else True
    masks = masks_for(topology)
    setup = dict(
        topology=topology, masks=masks, mode=MODE, sql={}, cpu=subprocess.check_output(["lscpu"], text=True)
    )
    stages = []
    rng = random.Random(SEED)
    refs = {}
    save("profiles/setup.json", setup)
    if MODE in ("tpch", "socket"):
        tpch(setup, stages, masks, rng)
    if MODE == "remote":
        remote(setup, stages, masks, rng)
    kinds = (
        ("control", "scaled", "fixed", "stream", "strings") if MODE in ("fleet", "pilot", "placement") else ()
    )
    for kind in kinds:
        os.sched_setaffinity(0, allowed)
        with duckdb.connect(
            config={"threads": min(64, VCPUS), "pin_threads": "off", "temp_directory": str(TEMP_DIR)}
        ) as db:
            setup["version"] = db.execute("select * from pragma_version()").fetchone()
            assert setup["version"][:2] == ("v2.0.0", "d54cbbe3df")
            ddl, queries = synthetic(kind)
            print("Building", kind, flush=True)
            for stmt in ddl:
                db.execute(stmt)
            setup["sql"][kind] = [ddl, queries, pages()]
            save("profiles/setup.json", setup)
            for block in range(1, PASSES + 1):
                cases = [(q, m) for q in queries for m in masks]
                rng.shuffle(cases)
                for q, m in cases:
                    measure(db, kind + "-" + q, queries[q], m, masks[m], block, refs, stages)
    save(
        "result.json",
        dict(
            operation=MODE,
            profile_mode=None,
            elapsed_seconds=sum(r["seconds"] for r in stages),
            validation=dict(status="passed", trials=len(stages), answers=len(stages)),
        ),
    )


if __name__ == "__main__":
    if MODE == "remote" and len(sys.argv) == 3:
        remote_worker(*sys.argv[1:])
    else:
        main()
