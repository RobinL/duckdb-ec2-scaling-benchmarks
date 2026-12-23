"""Check the downloaded data and run every example using local files only."""

import hashlib
import re
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent


def require(ok, message):
    if not ok:
        raise ValueError(message)


def main():
    digest, name = (ROOT / "data/SHA256SUMS").read_text().split()
    require(name == "data/duckdb_benchmarks.parquet", "Unexpected manifest entry")
    path = ROOT / name
    require(hashlib.sha256(path.read_bytes()).hexdigest() == digest, "SHA-256 mismatch")
    with duckdb.connect() as db:
        table = db.read_parquet(str(path))
        table.create_view("observations")
        stats = db.execute("""
            SELECT count(*), count(DISTINCT (run_id,stage_id,sample_number)),
                   count(DISTINCT (run_id,stage_id)), countif(included_in_analysis),
                   countif(included_in_analysis AND measurement_type='query'),
                   count(DISTINCT profile_id) FILTER (explain_analyze_json IS NOT NULL),
                   count(DISTINCT profile_id) FILTER (profile_text IS NOT NULL)
            FROM observations
        """).fetchone()
        require(
            stats == (45698, 45698, 19916, 44266, 43372, 3004, 24),
            f"Unexpected counts {stats}",
        )
        dictionary = (ROOT / "docs/data_dictionary.md").read_text()
        require(len(table.columns) == 85, "Unexpected column count")
        for key in table.columns:
            require(f"`{key}`" in dictionary, f"Missing documentation for {key}")
            if key.endswith("_json") or key in ("extra_parameters", "extra_metrics"):
                bad = db.execute(
                    f'SELECT count(*) FROM observations WHERE NOT json_valid("{key}")'
                ).fetchone()[0]
                require(bad == 0, f"Invalid JSON in {key}")
        invalid = db.execute("""
            SELECT count(*) FROM observations
            WHERE wall_time_ms <= 0 OR cpu_time_ms < 0 OR stage_end_epoch_s < stage_start_epoch_s
               OR included_in_analysis <> (exclusion_reason IS NULL)
               OR disk_covered_ms > 1000 * (stage_end_epoch_s - stage_start_epoch_s) + 0.001
        """).fetchone()[0]
        require(invalid == 0, f"Unexpected measurements in {invalid} rows")
        print(
            f"Verified {stats[0]:,} observations across {stats[2]:,} stages and {len(table.columns)} columns."
        )

    # Every example should be runnable on its own, including outside the checkout.
    readme = (ROOT / "README.md").read_text()
    sql = re.search(r"```sql\n(.*?)\n```", readme, flags=re.DOTALL).group(1)
    scripts = {"README.md": sql}
    scripts.update(
        {p.name: p.read_text() for p in sorted((ROOT / "examples").glob("*.sql"))}
    )
    for filename, script in scripts.items():
        with duckdb.connect() as db:
            sql = script.replace(f"'{name}'", "'" + str(path).replace("'", "''") + "'")
            sizes = []
            for statement in db.extract_statements(sql):
                result = db.execute(statement).fetchall()
                if result:
                    sizes.append(len(result))
            require(sizes, f"No results for {filename}")
            if filename == "README.md":
                rows = [
                    f"| {t} | {n} | {ms:,.1f} | {cpu:.1f} |" for t, n, ms, cpu in result
                ]
                require(
                    len(rows) == 6 and all(r in readme for r in rows),
                    "README table differs",
                )
            print(filename, sizes)


if __name__ == "__main__":
    main()
