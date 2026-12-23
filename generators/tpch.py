"""Build a fresh local database with DuckDB's TPC-H extension."""

import argparse
import math
from pathlib import Path

import duckdb


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--threads", type=int, default=2)
    parser.add_argument("--scale", type=float, default=0.01)
    parser.add_argument(
        "--compatibility", help="Optional storage compatibility version"
    )
    parser.add_argument(
        "--extension-directory", type=Path, help="Optional local DuckDB extension cache"
    )
    args = parser.parse_args()
    if not math.isfinite(args.scale) or args.scale <= 0 or args.threads <= 0:
        parser.error("Scale and thread count must be positive and finite")
    if args.output.exists():
        parser.error("Choose a new database path")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    config = {"threads": args.threads, "autoinstall_known_extensions": False}
    if args.extension_directory:
        config["extension_directory"] = str(args.extension_directory.resolve())
    if args.compatibility:
        config["storage_compatibility_version"] = args.compatibility
    # Verify extension availability before creating the output file.
    with duckdb.connect(config=config) as db:
        db.execute("LOAD tpch")
    with duckdb.connect(str(args.output), config=config) as db:
        db.execute("LOAD tpch")
        db.execute(f"CALL dbgen(sf={args.scale})")
        db.execute("CHECKPOINT")
        rows = db.execute("SELECT count(*) FROM lineitem").fetchone()[0]
        print(f"DuckDB {duckdb.__version__}, scale {args.scale:g}, {rows:,} line items")


if __name__ == "__main__":
    main()
