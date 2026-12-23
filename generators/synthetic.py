# /// script
# requires-python = ">=3.12"
# dependencies = ["duckdb==2.0.1"]
# ///
"""Build one native DuckDB dataset for the single-query scaling experiments.

Example: uv run generators/synthetic.py --rows 1000 --output local/sales.duckdb
Use the same completed file read-only for every benchmark version. No benchmark
query, profiling, network access or external source data is needed to build it.
"""

import argparse
import json
import math
import os
import time
from dataclasses import dataclass
from datetime import date, timedelta
from functools import cache
from pathlib import Path
from random import Random

import duckdb

STORAGE = "v0.10.2"  # Same reader compatibility as the cross-version TPC-H inputs.
CALENDAR_SLOTS = 16384
DEFAULT_BATCH = 50_000_000
MAX_ROWS = 16_000_000_000


@dataclass(frozen=True)
class Dataset:
    rows: int
    seed: int = 20261221
    pairs: bool = True

    def __post_init__(self):
        if not 1 <= self.rows <= MAX_ROWS or not 0 <= self.seed < 2**31:
            raise ValueError(
                "Expected 1–16,000,000,000 rows and a nonnegative 31-bit seed"
            )

    @property
    def sizes(self):
        # At 100m and above all four scales have exactly the same domains.
        # Shrink the domains for local previews so even tiny files have repeat buyers.
        return {
            "customer": 100_000_000
            if self.rows >= 100_000_000
            else max(1, self.rows // 4),
            "account": min(10_000_000, max(1, self.rows // 10)),
            "product": min(1_000_000, max(1, self.rows // 20)),
            "store": min(10_000, max(1, self.rows // 100)),
            "category": min(100, max(1, self.rows // 100)),
        }


def calendar():
    """Turn equal-volume slots into dates with growth, weekend and holiday peaks."""
    start = date(2023, 1, 1)
    days = (date(2026, 1, 1) - start).days
    weights = []
    for offset in range(days):
        day = start + timedelta(days=offset)
        weights.append(
            (1 + 0.4 * offset / days)
            * (1.2 if day.weekday() >= 5 else 1)
            * (1.5 if day.month in (11, 12) else 1)
        )
    slots = []
    total = sum(weights)
    cumulative = 0
    for offset, weight in enumerate(weights):
        cumulative += weight
        slots.extend(
            [offset] * (round(CALENDAR_SLOTS * cumulative / total) - len(slots))
        )
    return slots


def _stride(n, start):
    while math.gcd(n, start) != 1:
        start += 1
    return start


def _key_expressions(spec, name, stream):
    """One mandatory appearance per key, then skewed draws with replacement.

    A permutation of row indices spreads mandatory rows over the whole file.
    Permute the resulting ranks again so popular keys are not adjacent in ID space.
    No sort, per-key state, or probabilistic assumption about coverage.
    """
    n, d = spec.rows, spec.sizes[name]
    stride = _stride(n, 15485863 + stream * 32452843)
    scramble = _stride(d, 1000003 + stream * 7500049)
    shift = (spec.seed * (stream + 17) + 49979687 * stream) % n
    slot = f"((i * {stride}::BIGINT + {shift}) % {n})"
    h = f"h_{name}"
    low = f"({h} & 4294967295)"
    # Draw the band and the index within that band from disjoint bits.
    if d >= 100:
        a, b = d // 100, d // 10
        draw = f"""CASE WHEN ({h} >> 32) % 100 < 15 THEN {low} % {a}
                        WHEN ({h} >> 32) % 100 < 50 THEN {a} + {low} % {b - a}
                        ELSE {b} + {low} % {d - b} END"""
    else:
        draw = f"{h} % {d}"
    return (
        f"CASE WHEN {slot} < {d} THEN {slot} ELSE ({draw})::BIGINT END AS rank_{name}",
        f"((rank_{name} * {scramble} + {spec.seed + stream}) % {d})::INT AS {name}_id",
    )


def external_store(key):
    # One-to-one over the store domain, but spans a much wider INT range.
    return f"(({key}::BIGINT * 15485863 + 7919) % 100000000)::INT"


def _source(start, stop, parallel):
    if not parallel:
        return f"range({start}, {stop}) t(i)"
    # A single range() source runs on one worker in DuckDB 2.0.1. Scanning the
    # same native offset table for every batch lets workers take row groups.
    return f"(SELECT idx + {start}::BIGINT AS i FROM sale_offsets WHERE idx < {stop - start}) t"


@cache
def _letters() -> str:
    # One small constant for the entire run, with a bias towards common letters.
    # Avoid adjacent duplicates so a single transposition always changes the text.
    rng = Random(20261221)
    alphabet = "abcdefghijklmnopqrstuvwxyz" + "aaaeeeeeiiillnnnooorrsssttt"
    pool = []
    # Leave room for a 10-byte slice even at the last of 2^15 starting positions.
    while len(pool) < 32768 + 9:
        letter = rng.choice(alphabet)
        if not pool or letter != pool[-1]:
            pool.append(letter)
    return "".join(pool)


def pair_sql(start: int, stop: int, seed: int = 20261221, *, parallel=False) -> str:
    """Select pair_id, a, b for global row numbers in [start, stop).

    Every token is a slice of random letters, with no source records or names.
    Two 3–10 byte tokens straddle DuckDB's 12-byte inline string threshold.
    The low 30 bits of each hash choose two independent starting positions,
    the next six choose lengths, and the remaining bits choose edit types.
    The target mix is 10% exact, 10% deletion, 10% transposition, 15% initial,
    15% shared first token and 40% independently generated alternatives.
    """
    if not 0 <= start <= stop < 2**63:
        raise ValueError("Expected a non-negative BIGINT range")
    return f"""
        WITH seeds AS (
            SELECT i AS pair_id, hash(i, {int(seed)}::BIGINT) AS h, '{_letters()}' AS letters
            FROM {_source(start, stop, parallel)}
        ), tokens AS (
            SELECT pair_id, letters, hash(h) AS other, (h >> 36) % 20 AS kind,
                   substr(letters, 1 + (h & 32767)::INT, 3 + ((h >> 30) & 7)::INT) AS x,
                   substr(letters, 1 + ((h >> 15) & 32767)::INT, 3 + ((h >> 33) & 7)::INT) AS y
            FROM seeds
        ), pairs AS (
            SELECT pair_id, x, y, x || ' ' || y AS a, kind,
                   1 + (other >> 36)::INT % (length(x) - 1) AS swap_at,
                   1 + (other >> 36)::INT % length(y) AS drop_at,
                   substr(letters, 1 + (other & 32767)::INT, 3 + ((other >> 30) & 7)::INT) AS u,
                   substr(letters, 1 + ((other >> 15) & 32767)::INT, 3 + ((other >> 33) & 7)::INT) AS v
            FROM tokens
        )
        SELECT pair_id, a,
               CASE
                   WHEN kind < 2 THEN a
                   WHEN kind < 4 THEN concat(x, ' ', left(y, drop_at - 1), substr(y, drop_at + 1))
                   WHEN kind < 6 THEN concat(left(x, swap_at - 1), substr(x, swap_at + 1, 1),
                                             substr(x, swap_at, 1), substr(x, swap_at + 2), ' ', y)
                   WHEN kind < 9 THEN concat(left(x, 1), ' ', y)
                   WHEN kind < 12 THEN concat(x, ' ', v)
                   ELSE concat(u, ' ', v)
               END AS b
        FROM pairs
    """


def sales_sql(spec, start, stop, *, parallel=False):
    """Generate a transaction range with no dependency on batch size or parallelism."""
    if not 0 <= start <= stop <= spec.rows:
        raise ValueError("Invalid sales range")
    sizes = spec.sizes
    streams = ["customer", "account", "product", "store"]
    keys = [_key_expressions(spec, name, j) for j, name in enumerate(streams, 1)]
    hashes = ", ".join(
        f"hash(i + {j * 20_000_000_000}, {spec.seed}::BIGINT) AS h_{name}"
        for j, name in enumerate([*streams, "price", "details", "time"], 1)
    )
    ranks = ", ".join(k[0] for k in keys)
    ids = ", ".join(k[1] for k in keys)
    categories = sizes["category"]
    # The first products cover every category. Other products favour a small
    # set of popular categories, while each product always has one category.
    hot = max(1, categories // 10)
    return f"""
        WITH draws AS (
            SELECT i, day_no, {hashes}
            FROM {_source(start, stop, parallel)}
            JOIN sale_calendar ON slot = ((i * {CALENDAR_SLOTS}) // {spec.rows})::INT
        ), ranks AS (
            SELECT i, day_no, h_price, h_details, h_time, {ranks} FROM draws
        ), keys AS (
            SELECT i, day_no, h_price, h_details, h_time, {ids} FROM ranks
        ), attributes AS (
            SELECT *,
                CASE WHEN product_id < {categories} THEN product_id
                     WHEN (hash(product_id) >> 32) % 4 = 0 THEN (hash(product_id) % {hot})::INT
                     ELSE (hash(product_id) % {categories})::INT END AS category_id,
                (h_price >> 32)::BIGINT % 100 AS pct,
                (h_price & 4294967295)::BIGINT AS price,
                (h_details % 100)::INT AS discount_roll,
                ((h_details >> 32) % 100)::INT AS qty_roll
            FROM keys
        ), prices AS (
            SELECT *,
                CASE WHEN pct < 30 THEN 1 + price % 1000
                     WHEN pct < 70 THEN 1001 + price % 4000
                     WHEN pct < 75 AND category_id % 2 = 0 THEN 1001 + price % 4000
                     WHEN pct < 95 THEN 5001 + price % 15000
                     WHEN pct < 99 THEN 20001 + price % 80000
                     ELSE 100001 + price % 900000 END AS raw_cents
            FROM attributes
        )
        SELECT i AS transaction_id,
            TIMESTAMP '2023-01-01' + to_seconds(
                greatest(0, day_no - CASE WHEN (h_time >> 32) % 20 = 0
                    THEN 1 + ((h_time >> 40) % 3)::INT ELSE 0 END) * 86400
                + (h_time % 86400)::INT) AS transaction_ts,
            (CASE WHEN h_details >> 48 < 8192 THEN ((raw_cents - 1) // 100) * 100 + 99
                  WHEN h_details >> 48 < 16384 THEN ((raw_cents - 1) // 100) * 100 + 95
                  ELSE raw_cents END)::INT AS amount_cents,
            category_id, store_id, {external_store("store_id")} AS external_store_id,
            product_id, account_id, customer_id,
            (CASE WHEN discount_roll < 5 THEN NULL WHEN discount_roll < 75 THEN 0
                  WHEN discount_roll < 90 THEN 5 WHEN discount_roll < 98 THEN 10 ELSE 20 END)::SMALLINT
                AS discount_pct,
            (CASE WHEN qty_roll < 70 THEN 1 WHEN qty_roll < 90 THEN 2
                  ELSE 3 + qty_roll % 6 END)::SMALLINT AS quantity
        FROM prices
    """


def _install_calendar(db):
    db.execute(
        """CREATE TEMP TABLE sale_calendar AS
        SELECT (j-1)::INT AS slot, day_no
        FROM unnest(?::INT[]) WITH ORDINALITY AS t(day_no, j)""",
        [calendar()],
    )


def _create(db, spec, recipe):
    # No indexes or foreign keys: constraints would change ingest cost and query plans.
    db.execute("BEGIN")
    db.execute(
        "CREATE TABLE generation AS SELECT ? AS recipe, 0::BIGINT AS sales_rows, 0::BIGINT AS pair_rows",
        [recipe],
    )
    for name in ("store", "customer"):
        external = (
            f", {external_store('i')} AS external_store_id" if name == "store" else ""
        )
        db.execute(f"""CREATE TABLE {name}s AS
            SELECT i::INT AS {name}_id{external},
                   (1 + hash(i, {spec.seed}::BIGINT, {spec.sizes[name]}) % 31)::INT AS weight
            FROM range({spec.sizes[name]}) AS t(i)""")
    db.execute("CREATE TABLE sales AS " + sales_sql(spec, 0, 0))
    if spec.pairs:
        db.execute("CREATE TABLE name_pairs AS " + pair_sql(0, 0, spec.seed))
    db.execute("COMMIT")


def _append(db, table, counter, start, stop, sql):
    # The progress marker and rows become durable together, including after WAL recovery.
    db.execute("BEGIN")
    inserted = db.execute(f"INSERT INTO {table} " + sql).fetchone()[0]
    if inserted != stop - start:
        raise ValueError(f"{table}: expected {stop - start} new rows, got {inserted}")
    db.execute(f"UPDATE generation SET {counter} = ?", [stop])
    db.execute("COMMIT")


def generate(
    path,
    spec,
    *,
    threads=None,
    memory_limit=None,
    batch_rows=DEFAULT_BATCH,
    resume=False,
):
    """Build or explicitly resume one file. Close it before opening read-only readers."""
    path = Path(path)
    if batch_rows < 1 or (threads is not None and threads < 1):
        raise ValueError("Batch size and thread count must be positive")
    if resume and not path.is_file():
        raise FileNotFoundError(path)
    if path.exists() and not resume:
        raise FileExistsError(
            f"{path} already exists. Use a new path or --resume for a partial build."
        )
    path.parent.mkdir(parents=True, exist_ok=True)
    config = {
        "storage_compatibility_version": STORAGE,
        "threads": threads or min(os.cpu_count() or 1, 64),
        "preserve_insertion_order": False,
    }
    if memory_limit:
        config["memory_limit"] = memory_limit
    # Threads may write row groups in any order inside a batch. Bound the time span
    # of each sales batch to retain date locality without a global transaction sort.
    sale_batch = min(batch_rows, max(2_000_000, spec.rows // 48))
    phase_seconds = {}
    begin = time.perf_counter()
    with duckdb.connect(str(path), config=config) as db:
        _install_calendar(db)
        recipe = json.dumps(
            {
                "revision": 1,
                "rows": spec.rows,
                "seed": spec.seed,
                "pairs": spec.pairs,
                "domains": spec.sizes,
                "storage": STORAGE,
                "generator": db.execute("FROM pragma_version()").fetchone()[:2],
                "batch_rows": batch_rows,
                "threads": config["threads"],
            },
            sort_keys=True,
        )
        if not resume:
            _create(db, spec, recipe)
        saved, sales_rows, pair_rows = db.execute("SELECT * FROM generation").fetchone()
        if saved != recipe:
            raise ValueError(
                "Resume requires the original recipe, version, batch size and threads"
            )
        # At most one batch of offsets in memory, even for 16 billion rows.
        offset_count = min(spec.rows, batch_rows if spec.pairs else sale_batch)
        db.execute(
            f"CREATE TEMP TABLE sale_offsets AS SELECT i AS idx FROM range({offset_count}) t(i)"
        )
        tasks = [
            (
                "sales",
                "sales_rows",
                sales_rows,
                sale_batch,
                lambda a, b: sales_sql(spec, a, b, parallel=True),
            )
        ]
        if spec.pairs:
            tasks.append(
                (
                    "name_pairs",
                    "pair_rows",
                    pair_rows,
                    batch_rows,
                    lambda a, b: pair_sql(a, b, spec.seed, parallel=True),
                )
            )
        phase_seconds["setup"] = time.perf_counter() - begin
        for table, counter, done, batch, select in tasks:
            table_start = time.perf_counter()
            if (
                not 0 <= done <= spec.rows
                or db.execute(f"SELECT count(*) FROM {table}").fetchone()[0] != done
            ):
                raise ValueError(f"Inconsistent {table} progress")
            for start in range(done, spec.rows, batch):
                stop = min(start + batch, spec.rows)
                _append(db, table, counter, start, stop, select(start, stop))
                print(
                    f"{table}: {stop:,}/{spec.rows:,} rows ({time.perf_counter() - begin:.2f}s)",
                    flush=True,
                )
            db.execute("CHECKPOINT")
            phase_seconds[table] = time.perf_counter() - table_start
    elapsed = time.perf_counter() - begin
    phase_seconds["close"] = elapsed - sum(phase_seconds.values())
    return {
        "recipe": json.loads(recipe),
        "bytes": path.stat().st_size,
        "seconds": elapsed,
        "phase_seconds": phase_seconds,
    }


def audit(path):
    """Optional sequential checks. Keep aggregate state bounded even at 16bn rows."""
    with duckdb.connect(str(path), read_only=True) as db:
        recipe, sales, pairs = db.execute("SELECT * FROM generation").fetchone()
        spec = json.loads(recipe)
        if sales != spec["rows"] or pairs != (sales if spec["pairs"] else 0):
            raise ValueError("Incomplete dataset")
        result = {}
        checks = {
            "sales": f"""SELECT count(*) AS rows, min(transaction_ts) AS first_sale, max(transaction_ts) AS last_sale,
                sum(amount_cents) AS total_cents, avg(amount_cents) AS mean_cents,
                countif(amount_cents > 15000) AS above_150,
                countif(transaction_ts >= TIMESTAMP '2025-10-01') AS last_quarter,
                countif(discount_pct IS NULL) AS missing_discount,
                countif(external_store_id <> {external_store("store_id")}) AS invalid_stores
                FROM sales""",
        }
        if pairs:
            checks["name_pairs"] = """SELECT count(*) AS rows, countif(a=b) AS exact,
                countif(length(a)<=12) AS inline_a, countif(length(b)<=12) AS inline_b,
                min(length(a)) AS shortest_a, max(length(a)) AS longest_a
                FROM name_pairs"""
        for table, query in checks.items():
            row = db.execute(query)
            result[table] = dict(
                zip([c[0] for c in row.description], row.fetchone(), strict=True)
            )
            if result[table]["rows"] != sales or result[table].get("invalid_stores"):
                raise ValueError(f"Unexpected {table} contents")
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output", type=Path, required=True, help="New native DuckDB file"
    )
    parser.add_argument(
        "--rows", type=int, default=1000, help="Rows per fact table (default 1000)"
    )
    parser.add_argument("--seed", type=int, default=20261221)
    parser.add_argument("--threads", type=int)
    parser.add_argument("--memory-limit", help="DuckDB memory limit, e.g. 32GB")
    parser.add_argument(
        "--batch-rows",
        type=int,
        default=DEFAULT_BATCH,
        help="Maximum rows per transaction",
    )
    parser.add_argument(
        "--no-pairs", action="store_true", help="Only build sales and dimensions"
    )
    parser.add_argument(
        "--resume",
        action="store_true",
        help="Continue an interrupted build with the same parameters",
    )
    parser.add_argument(
        "--audit",
        action="store_true",
        help="Run an additional scan for validation statistics",
    )
    args = parser.parse_args()
    spec = Dataset(args.rows, args.seed, not args.no_pairs)
    report = generate(
        args.output,
        spec,
        threads=args.threads,
        memory_limit=args.memory_limit,
        batch_rows=args.batch_rows,
        resume=args.resume,
    )
    if args.audit:
        report["audit"] = audit(args.output)
    print(json.dumps(report, indent=2, default=str))


if __name__ == "__main__":
    main()
