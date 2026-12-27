"""Check the downloaded data and run every example using local files only."""

import hashlib
import json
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
            stats == (55386, 55386, 23889, 53936, 53042, 3604, 24),
            f"Unexpected counts {stats}",
        )
        db.execute("""
            CREATE TEMP VIEW spill AS
            SELECT run_id, query_id, input_rows, threads, memory_limit, mode, profile_id,
                   count(*) AS calls, count(DISTINCT stage_id) AS stages,
                   count(DISTINCT pass_number) AS passes,
                   count(DISTINCT explain_analyze_json) AS diagnostics,
                   min(json_extract_string(explain_analyze_json,
                       '$.system.total_bytes_spilled')::BIGINT) AS spilled,
                   countif(included_in_analysis AND validation_status='passed'
                       AND profile_scope='separate_execution' AND profile_peak_temp_dir_bytes >= 0
                       AND json_extract_string(extra_metrics, '$.total_bytes_spilled')::BIGINT =
                           json_extract_string(explain_analyze_json,
                               '$.system.total_bytes_spilled')::BIGINT) AS passed
            FROM observations WHERE experiment='spill'
            GROUP BY ALL
        """)
        coverage = db.execute("""
            SELECT count(*), count(DISTINCT profile_id), count(DISTINCT run_id),
                   count(DISTINCT query_id), countif(mode='nvme'), countif(mode='gp3'),
                   countif(spilled>0), sum(calls),
                   countif(calls=4 AND passed=4 AND stages=2 AND passes=2 AND diagnostics=1)
            FROM spill
        """).fetchone()
        require(
            coverage == (600, 600, 12, 8, 576, 24, 57, 2400, 600),
            f"Unexpected spill measurements {coverage}",
        )
        pairs = db.execute("""
            SELECT count(*) FROM spill n JOIN spill g
            USING (run_id, query_id, input_rows, threads, memory_limit)
            WHERE n.mode='nvme' AND g.mode='gp3'
        """).fetchone()[0]
        require(pairs == 24, f"Found {pairs} matched storage comparisons")
        counts = dict(
            db.execute("""
            SELECT experiment, count(*) FROM observations
            WHERE starts_with(experiment, 'arch_') OR experiment = 'smt'
            GROUP BY experiment
        """).fetchall()
        )
        require(
            counts
            == {
                "arch_fleet": 1620,
                "arch_pilot": 18,
                "arch_placement": 675,
                "arch_remote": 120,
                "arch_tpch": 4730,
                "smt": 125,
            },
            f"Unexpected placement counts {counts}",
        )
        suites = db.execute("""
            SELECT count(*) FROM (
                SELECT run_id, stage_id FROM observations WHERE experiment='arch_tpch'
                GROUP BY run_id, stage_id
                HAVING count(*)=22 AND count(DISTINCT query_id)=22
                   AND bool_and(query_id=printf('tpch_q%02d',sample_number))
                   AND abs(sum(wall_time_ms) -
                       max((extra_metrics::JSON->>'suite_seconds')::DOUBLE)*1000) < 0.000001
            )
        """).fetchone()[0]
        require(suites == 215, f"Found {suites} complete TPC-H suites")
        bad_masks = db.execute("""
            SELECT count(*) FROM observations
            WHERE (starts_with(experiment,'arch_') OR experiment='smt') AND (
                json_array_length(extra_parameters, '$.cpu_mask') IS DISTINCT FROM threads
                OR (extra_parameters::JSON->>'active_cores')::INT *
                   (extra_parameters::JSON->>'threads_per_core')::INT IS DISTINCT FROM threads
                OR included_in_analysis IS DISTINCT FROM (experiment <> 'arch_pilot'))
        """).fetchone()[0]
        require(bad_masks == 0, "Invalid CPU placement or inclusion flags")
        cases = json.loads((ROOT / "benchmarks/placement/cases.json").read_text())
        runs = set(
            db.execute("""
            SELECT DISTINCT run_id, instance_type, experiment FROM observations
            WHERE starts_with(experiment, 'arch_') OR experiment = 'smt'
        """).fetchall()
        )
        require(
            len(runs) == len(cases) == 19
            and runs
            == {
                (case["run_id"], case["host"], case["experiment"])
                for case in cases.values()
            },
            "Placement presets differ from the recorded runs",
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
