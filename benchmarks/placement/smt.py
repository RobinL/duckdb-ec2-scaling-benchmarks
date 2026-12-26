"""DuckDB 2.0.0 field-guide worker used for the SMT cases."""

import json
import math
import os
import random
import statistics
import subprocess
import time
from pathlib import Path

import duckdb

# run.py creates a new working directory for each replay.
CONFIG = json.loads(Path("settings.json").read_text())["settings"]
WORK_DIR = Path.cwd() / "work"
OUTPUT_DIR = Path.cwd() / "output"
TEMP_DIR = Path.cwd() / "spill"
STUDY = CONFIG["STUDY"]
FULL = CONFIG["FULL"]
SMT = CONFIG["SMT"]
VCPUS = CONFIG["VCPUS"]
SIZES = CONFIG["SIZES"]
THREADS = CONFIG["THREADS"]
KEYS = CONFIG["KEYS"]
SEED = CONFIG["SEED"]
PASSES = CONFIG["PASSES"]
REPEATS = CONFIG["REPEATS"]
STRIDE = CONFIG["STRIDE"]
DISTINCT_KEYS = CONFIG["DISTINCT_KEYS"]


def save(name, data):
    p = WORK_DIR / name
    tmp = p.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, allow_nan=False) + "\n")
    tmp.replace(p)


def query(db, sql):
    return db.execute(sql).fetchall()


def settings(db):
    keys = ("threads", "pin_threads", "memory_limit", "preserve_insertion_order", "perfect_ht_threshold")
    values = query(db, "SELECT " + ",".join(f"current_setting('{key}')" for key in keys))[0]
    return dict(zip(keys, values, strict=True))


def io():
    if not FULL:
        return {}
    return {
        k: int(v)
        for k, v in (x.split(":") for x in Path("/proc/self/io").read_text().splitlines())
        if k in ("read_bytes", "write_bytes")
    }


def aggregate(column):
    return f"SELECT count(*),sum(total),max(total) FROM (SELECT {column},sum(cents) total FROM fact GROUP BY {column})"


def join(column, n):
    return f"SELECT sum(cents*weight) FROM fact JOIN d{n} ON {column}=id"


def shape_schema(n):
    d = DISTINCT_KEYS
    assert n % d == 0 and n >= 10 * d and d <= 10**8
    variants = {
        "integer": "id",
        "bigint": "id::BIGINT",
        "spaced": "(id::BIGINT*10000000)",
        "short": "lpad(id::VARCHAR,8,'0')",
        "long": "lpad(id::VARCHAR,24,'0')",
    }
    columns = ", ".join(f"{expr} AS key_{key}" for key, expr in variants.items())
    extras = ", ".join(f"(hash(i+{j})%10000)::INT AS v{j}" for j in range(1, 8))
    ddl = [
        f"""CREATE TABLE fact AS SELECT (1+hash(i)%10000)::INT cents,
            {columns}, IF(k<{n // 10},id,0) AS key_skew, {extras}
            FROM (SELECT i,k,(k%{d})::INT id FROM
                (SELECT i,(i*{STRIDE})%{n} k FROM range({n}) t(i)))""",
        f"""CREATE TABLE dim AS SELECT {columns},(1+(id%1000)%31)::INT weight
            FROM (SELECT i::INT id FROM range({d}) t(i))""",
        "CREATE TABLE slim AS SELECT key_integer,cents FROM fact",
        "CREATE TABLE ordered AS SELECT key_integer,cents FROM fact ORDER BY key_integer",
        "CREATE TABLE shuffled AS SELECT key_integer,cents FROM fact ORDER BY hash(key_integer,cents)",
    ]
    sql = {"scan": "SELECT sum(cents) FROM fact"}
    for key in [*variants, "skew", "slim", "ordered", "shuffled"]:
        table = key if key in ("slim", "ordered", "shuffled") else "fact"
        left = "key_integer" if table != "fact" else "key_" + key
        right = "key_integer" if key == "skew" else left
        sql["group_" + key] = aggregate(left).replace("FROM fact", "FROM " + table)
        sql["join_" + key] = f"SELECT sum(cents*weight) FROM {table} f JOIN dim d ON f.{left}=d.{right}"
    sums = ", ".join(f"sum(v{j}) s{j}" for j in range(1, 8))
    outer = ", ".join(f"max(s{j})" for j in range(1, 8))
    sql["group_eight"] = f"""SELECT count(*),sum(total),max(total),{outer}
        FROM (SELECT key_integer,sum(cents) total,{sums} FROM fact GROUP BY key_integer)"""
    return ddl, sql


def layout_schema(n):
    d = DISTINCT_KEYS
    assert n % d == 0 and math.gcd(n, STRIDE) == 1
    ddl = [
        f"""CREATE TABLE fact AS SELECT ((i*{STRIDE})%{d})::INT AS customer,
            (1+hash(i)%10000)::INT AS cents FROM range({n}) t(i)"""
    ]
    sql = {}
    for fmt in ("native", "parquet"):
        for suffix in ("plain", "sorted"):
            name = fmt + "_" + suffix
            source = "SELECT * FROM fact" + (" ORDER BY customer" if suffix == "sorted" else "")
            if fmt == "native":
                ddl.append(f"CREATE TABLE {name} AS {source}")
                table = name
            else:
                file = str(OUTPUT_DIR / f"{n}-{name}.parquet").replace("'", "''")
                ddl.append(f"COPY ({source}) TO '{file}' (FORMAT PARQUET, COMPRESSION ZSTD)")
                table = f"read_parquet('{file}')"
            sql[f"group_{name}"] = aggregate("customer").replace("FROM fact", "FROM " + table)
            sql[f"scan_{name}"] = f"SELECT sum(cents) FROM {table}"
    return ddl, sql


def layout_input(n, db, ddl):
    db.execute(ddl[0])
    db.execute("CHECKPOINT")
    subtotal = query(db, aggregate("customer"))[0]
    assert subtotal[0] == DISTINCT_KEYS
    builds = []
    for i, statement in enumerate(ddl[1:]):
        mode = ("native_plain", "native_sorted", "parquet_plain", "parquet_sorted")[i]
        path = OUTPUT_DIR / f"{n}-{mode}.parquet"
        start = time.perf_counter()
        db.execute(statement)
        db.execute("CHECKPOINT")
        elapsed = time.perf_counter() - start
        if i < 2:
            table, pos = mode, "rowid"
            encodings = query(
                db,
                f"""SELECT column_name,compression,count(*) FROM
                pragma_storage_info('{table}') GROUP BY ALL ORDER BY 1,2""",
            )
        else:
            table = "read_parquet('" + str(path).replace("'", "''") + "',file_row_number=true)"
            pos = "file_row_number"
            encodings = []
        check = query(
            db,
            f"""SELECT count(*),sum(cents),
            count(*) FILTER (WHERE customer != {pos}//{n // DISTINCT_KEYS}) FROM {table}""",
        )[0]
        assert check[:2] == (n, subtotal[1]) and (check[2] == 0) == mode.endswith("sorted")
        builds.append(
            dict(
                mode=mode,
                seconds=elapsed,
                validation=check,
                encodings=encodings,
                file_bytes=path.stat().st_size if i >= 2 else None,
            )
        )
        print(mode, elapsed, flush=True)
    refs = {}
    for build in builds:
        refs["group_" + build["mode"]] = list(subtotal)
        refs["scan_" + build["mode"]] = [subtotal[1]]
    return builds, refs


def schema(n):
    if n % 10000 or n > 10**9 or math.gcd(STRIDE, n) != 1:
        raise ValueError(n)
    expressions = ["(1+hash(i)%10000)::INT AS cents"]
    extra = []
    sql = {"scan": "SELECT sum(cents) FROM fact"}
    if STUDY == "shape":
        return shape_schema(n)
    if STUDY == "layout":
        return layout_schema(n)
    if STUDY == "outlier":
        d = DISTINCT_KEYS
        assert n % d == 0 and d <= 1_000_000
        sql = {}
        fact = ["(1+hash(i)%10000)::INT AS cents"]
        dim = ["(1+(id%1000)%31)::INT AS weight"]
        for highest in [d - 1, 1048575, 1048576, 1048577, 10000000]:
            col = f"k{highest}"
            expression = f"if(id={d - 1},{highest},id)::INT AS {col}"
            fact.append(expression)
            dim.append(expression)
            sql[f"join{highest}"] = f"SELECT sum(cents*weight) FROM fact JOIN dim USING ({col})"
        return [
            f"""CREATE TABLE fact AS SELECT {", ".join(fact)}
               FROM (SELECT i,((i*{STRIDE})%{d})::INT id FROM range({n}) t(i))""",
            f"CREATE TABLE dim AS SELECT {', '.join(dim)} FROM (SELECT i::INT id FROM range({d}) t(i))",
        ], sql
    if STUDY == "pressure":
        expressions = [f"(1+hash(i+{j})%10000)::INT AS v{j}" for j in range(8)]
        sql = {}
        for groups in [n // 10, n // 2]:
            expressions.append(f"(k%{groups})::INT AS g{groups}")
            for count in (1, 8):
                partial = ", ".join(f"sum(v{j}) AS s{j}" for j in range(count))
                totals = ", ".join(f"sum(s{j})" for j in range(count))
                sql[f"group_{groups}_{count}"] = f"""SELECT count(*),{totals}
                    FROM (SELECT g{groups}, {partial} FROM fact GROUP BY g{groups})"""
        return [
            f"""CREATE TABLE fact AS SELECT {", ".join(expressions)} FROM
            (SELECT i,(i*{STRIDE})%{n} k FROM range({n}) t(i))"""
        ], sql
    if STUDY == "size":
        dims = [1000, n // 10]
        expressions += ["(k%1000)::INT AS small_id", f"(k%{n // 10})::INT AS customer"]
        sql.update(group=aggregate("customer"), small=join("small_id", 1000), large=join("customer", n // 10))
        # Physically repeat fixed strings, keeping the number of comparisons proportional to rows.
        base = min(10_000_000, n)
        assert n % base == 0
        extra += [
            f"""CREATE TABLE strings AS SELECT left(md5(i::VARCHAR),12) a,
                       left(md5((i+{base})::VARCHAR),12) b FROM range({base}) t(i)"""
        ]
        if n == base:
            sql["jaro"] = "SELECT sum(jaro_winkler_similarity(a,b)) FROM strings"
        else:
            extra.append(f"CREATE TABLE words AS SELECT a,b FROM strings CROSS JOIN range({n // base})")
            sql["jaro"] = "SELECT sum(jaro_winkler_similarity(a,b)) FROM words"
    elif STUDY == "joins":
        dims = KEYS
        for d in dims:
            assert n % d == 0 and d % 1000 == 0
            expressions.append(f"(k%{d})::INT AS g{d}")
            sql[f"join{d}"] = join(f"g{d}", d)
    elif STUDY == "settings":
        dims = [n // 10]
        for d in (1000, 4094, 4095, 100000, 1000000):
            expressions.append(f"(k%{d})::INT AS g{d}")
            sql[f"g{d}"] = aggregate(f"g{d}")
        expressions += ["((k%1000)*1000)::INT AS sparse", f"(k%{n // 10})::INT AS customer"]
        sql.update(sparse=aggregate("sparse"), large=join("customer", n // 10))
    else:
        raise ValueError(STUDY)
    ddl = [
        f"CREATE TABLE fact AS SELECT {', '.join(expressions)} FROM (SELECT i,(i*{STRIDE})%{n} k FROM range({n}) t(i))"
    ]
    for d in sorted(set(dims)):
        ddl.append(f"CREATE TABLE d{d} AS SELECT i::INT id,(1+(i%1000)%31)::INT weight FROM range({d}) t(i)")
    return ddl + extra, sql


def configuration_grid(n):
    _, sql = schema(n)
    if STUDY != "settings":
        return [(q, t, "standard", {}) for q in sql for t in (THREADS or [VCPUS // 2, VCPUS])]
    cases = []
    for t in THREADS:
        for q in sql:
            cases.append((q, t, "standard", {}))
            if q.startswith("g") or q == "sparse":
                cases.append((q, t, "perfect20", {"perfect_ht_threshold": 20}))
                if q in ("g1000", "g4094"):
                    cases.append((q, t, "general", {"perfect_ht_threshold": 0}))
            if q in ("scan", "g100000", "g1000000", "large"):
                cases.extend(
                    (q, t, k, v)
                    for k, v in [
                        ("unordered", {"preserve_insertion_order": False}),
                        ("pinned", {"pin_threads": "on"}),
                        ("free", {"pin_threads": "off"}),
                    ]
                )
    return cases


def reference(db, n, sql):
    if STUDY == "outlier":
        result = query(db, f"SELECT count(*),sum(cents*(1+(k{DISTINCT_KEYS - 1}%1000)%31)) FROM fact")[0]
        assert result[0] == n
        return {q: [result[1]] for q in sql}
    if STUDY == "pressure":
        totals = query(db, "SELECT count(*)," + ",".join(f"sum(v{j})" for j in range(8)) + " FROM fact")[0]
        assert totals[0] == n
        return {q: [int(q.split("_")[1]), *totals[1 : 1 + int(q.split("_")[2])]] for q in sql}
    subtotal = query(db, "SELECT count(*),sum(cents) FROM fact")[0]
    assert subtotal[0] == n
    refs = {"scan": [subtotal[1]]}
    if STUDY == "shape":
        for q in ("group_integer", "group_skew", "group_eight"):
            refs[q] = list(query(db, sql[q])[0])
            assert refs[q][:2] == [DISTINCT_KEYS, subtotal[1]]
        assert refs["group_eight"][:3] == refs["group_integer"]
        for key in ("integer", "skew"):
            refs["join_" + key] = [query(db, f"SELECT sum(cents*(1+(key_{key}%1000)%31)) FROM fact")[0][0]]
        for q in sql:
            if q not in refs:
                refs[q] = refs[q.split("_")[0] + "_integer"]
        return refs
    if STUDY == "joins" or "large" in sql:
        id_col = {"size": "small_id", "settings": "customer", "joins": f"g{KEYS[0]}"}[STUDY]
        weighted = query(db, f"SELECT sum(cents*(1+({id_col}%1000)%31)) FROM fact")[0][0]
    for q, statement in sql.items():
        if q == "scan":
            continue
        if q == "jaro":
            base = min(10_000_000, n)
            assert query(db, "SELECT count(*) FROM " + ("words" if n != base else "strings"))[0][0] == n
            refs[q] = [query(db, "SELECT sum(jaro_winkler_similarity(a,b)) FROM strings")[0][0] * (n // base)]
        elif q in ("large", "small") or q.startswith("join"):
            refs[q] = [weighted]
        else:
            refs[q] = list(query(db, statement)[0])
            groups = n // 10 if q == "group" else 1000 if q == "sparse" else int(q[1:])
            assert refs[q][:2] == [min(n, groups), subtotal[1]]
    if STUDY == "settings":
        assert refs["g1000"] == refs["sparse"]
    return refs


def connection(path, create=False):
    return duckdb.connect(str(path), read_only=not create, config={"temp_directory": str(TEMP_DIR)})


def prepare(n):
    path = OUTPUT_DIR / f"{n}.duckdb"
    ddl, sql = schema(n)
    print("Generating", n, flush=True)
    with connection(path, True) as db:
        db.execute(f"SET threads={min(VCPUS, 64)}")
        if STUDY == "layout":
            builds, refs = layout_input(n, db, ddl)
            return dict(sql=sql, ddl=ddl, refs=refs, builds=builds, size=path.stat().st_size)
        db.execute("SET force_compression='uncompressed'")
        db.execute("SET preserve_insertion_order=false")
        for stmt in ddl:
            db.execute(stmt)
        db.execute("CHECKPOINT")
        storage = query(
            db,
            """SELECT column_name,compression,count(distinct row_group_id)
            FROM pragma_storage_info('fact') GROUP BY ALL ORDER BY 1,2""",
        )
        assert all(c in ("Uncompressed", "Constant") for _, c, _ in storage)
        refs = reference(db, n, sql)
    return dict(sql=sql, ddl=ddl, refs=refs, storage=storage, size=path.stat().st_size)


def execute_once(db, sql):
    cpu = time.process_time_ns()
    start = time.perf_counter_ns()
    answer = query(db, sql)
    elapsed = (time.perf_counter_ns() - start) * 1e-9
    used = (time.process_time_ns() - cpu) * 1e-9
    assert len(answer) == 1
    return dict(seconds=elapsed, cpu=used, answer=list(answer[0]))


def smt_masks(topology):
    nodes = {}
    for cpu, core, socket, node in sorted(topology):
        nodes.setdefault(node, {}).setdefault((socket, core), []).append(cpu)
    assert len(nodes) in (1, 2)
    cores = []
    for mapping in nodes.values():
        assert len(mapping) == 32 and all(len(pair) == 2 for pair in mapping.values())
        cores.extend(list(mapping.values())[: 32 // len(nodes)])
    masks = {"A": sorted(pair[0] for pair in cores), "B": sorted(cpu for pair in cores for cpu in pair)}
    if len(nodes) == 2:
        masks["C"] = sorted(pair[0] for mapping in nodes.values() for pair in mapping.values())
    return masks


def verify_workers(cpus, baseline):
    # DuckDB pins its background workers in CPU order. The caller takes the last CPU.
    observed = {}
    for task in Path("/proc/self/task").iterdir():
        if task.name in baseline:
            continue
        try:
            mask = os.sched_getaffinity(int(task.name))
        except ProcessLookupError:
            continue
        if len(mask) == 1:
            observed[task.name] = next(iter(mask))
    assert sorted(observed.values()) == cpus, (observed, cpus)
    return observed


def run_case(n, case, block, info, cpus=None):
    q, t, mode, options = case
    name = f"{n}-{block}-{q}-{t}-{mode}"
    save("stage-state.json", {"phase": name})
    sql = info["sql"][q]
    if cpus:
        baseline = {t.name for t in Path("/proc/self/task").iterdir()} - {str(os.getpid())}
        os.sched_setaffinity(0, cpus)
    with connection(OUTPUT_DIR / f"{n}.duckdb") as db:
        if cpus:
            db.execute("SET threads=1")
            db.execute("SET pin_threads='on'")
        db.execute(f"SET threads={t}")
        for key, value in options.items():
            db.execute(f"SET {key}='{value}'")
        observed = settings(db)
        assert int(observed["threads"]) == t
        assert all(str(observed[k]).lower() == str(v).lower() for k, v in options.items())
        plan = json.loads(query(db, "EXPLAIN (FORMAT JSON) " + sql)[0][-1])
        if cpus:
            os.sched_setaffinity(0, [cpus[-1]])
        warm = execute_once(db, sql)
        workers = verify_workers(cpus, baseline) if cpus else {}
        before = io()
        start = time.time()
        repeats = max(REPEATS, 5) if not cpus and (n <= 100_000_000 or q == "scan") else REPEATS
        samples = [execute_once(db, sql) for _ in range(repeats)]
        end = time.time()
        changes = {k: v - before[k] for k, v in io().items()}
        diagnostic = {}
        if cpus:
            assert verify_workers(cpus, baseline) == workers
            diagnostic["worker_cpus"] = workers
        if STUDY == "pressure":
            profile = json.loads(query(db, "EXPLAIN (ANALYZE, FORMAT JSON) " + sql)[0][-1])
            diagnostic["profile"] = profile
        for result in [warm, *samples]:
            expected = info["refs"][q]
            if q == "jaro":
                assert math.isclose(result["answer"][0], expected[0], rel_tol=1e-8)
            else:
                assert result["answer"] == expected, (name, result, expected)
        save(
            "profiles/" + name + ".json",
            dict(query_name=sql, plan=plan, warm=warm, settings=observed, samples=samples, **diagnostic),
        )
    elapsed = sum(v["seconds"] for v in samples)
    return dict(
        name=name,
        query=q,
        mode=mode,
        rows=n,
        threads=t,
        block=block,
        samples=samples,
        io=changes,
        time=start,
        end=end,
        seconds=statistics.median(v["seconds"] for v in samples),
        elapsed=elapsed,
        exclusive_seconds=elapsed,
        cpu_seconds=sum(v["cpu"] for v in samples),
        timing_source="measured",
        status="passed",
    )


def main():
    (WORK_DIR / "profiles").mkdir(parents=True, exist_ok=True)
    OUTPUT_DIR.mkdir(exist_ok=True)
    topology = []
    if FULL:
        topology = [
            list(map(int, line.split(",")))
            for line in subprocess.check_output(["lscpu", "-p=CPU,CORE,SOCKET,NODE"], text=True).splitlines()
            if not line.startswith("#")
        ]
        assert len(os.sched_getaffinity(0)) == len(topology) == VCPUS
    with duckdb.connect() as db:
        version = query(db, "SELECT * FROM pragma_version()")[0]
        assert version[:2] == ("v2.0.0", "d54cbbe3df")
        defaults = settings(db)
    rng = random.Random(SEED)
    stages = []
    setup = dict(
        study=STUDY, vcpu=VCPUS, topology=topology, version=version, defaults=defaults, inputs={}, plan=[]
    )
    for n in SIZES:
        inputs = prepare(n)
        setup["inputs"][n] = inputs
        cases = configuration_grid(n)
        if SMT:
            allowed = os.sched_getaffinity(0)
            masks = setup["masks"] = smt_masks(topology)
            cases = [
                (q, len(mask), mode, {"pin_threads": "on"})
                for q in inputs["sql"]
                for mode, mask in masks.items()
            ]
        for block in range(1, PASSES + 1):
            rng.shuffle(cases)
            setup["plan"].extend((n, block, case) for case in cases)
        save("profiles/setup.json", setup)
        for size, block, case in setup["plan"][len(stages) :]:
            if SMT:
                try:
                    row = run_case(size, case, block, inputs, masks[case[2]])
                finally:
                    os.sched_setaffinity(0, allowed)
            else:
                row = run_case(size, case, block, inputs)
            stages.append(row)
            save("stages.json", stages)
            print(len(stages), row["name"], round(row["seconds"], 5), flush=True)
    save(
        "result.json",
        dict(
            operation=STUDY,
            profile_mode=None,
            elapsed_seconds=sum(r["elapsed"] for r in stages),
            validation=dict(
                status="passed", trials=len(stages), answers=sum(len(s["samples"]) for s in stages)
            ),
        ),
    )


if __name__ == "__main__":
    main()
