"""Compute the published answers from the approved files with python -m analysis.reproduce.

DuckDB rebuilds both Gold tables from the sources, without any pipeline code. It keeps the files in data/,
about 2.6 GB. For a check without downloads, run python -m analysis.app_trips."""

import argparse
import hashlib
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.request import urlopen

import duckdb

from analysis.report import changed_gap_note, check_results, load_queries, render_answers
from sdp.config import Config, ManifestEntry, approved_files, load_config, load_manifest
from sdp.gaps import load_known_gaps, split_by_version
from validation.reference import versions_digest

ROOT = Path(__file__).resolve().parents[1]


def verify(path: Path, entry: ManifestEntry) -> None:
    with path.open("rb") as source:
        digest = hashlib.file_digest(source, "sha256").hexdigest()
    if digest != entry.sha256 or entry.bytes not in (None, path.stat().st_size):
        raise ValueError(f"{path.name} differs from the manifest. Check the source and local copy.")


def local_file(entry: ManifestEntry, directory: Path, approved_only: bool = True) -> Path:
    """Reuse verified copies and keep incomplete downloads out of the cache."""
    if (approved_only and not entry.approved) or Path(entry.file_name).name != entry.file_name:
        raise ValueError(f"Expected an approved file name, got {entry.file_name!r}")
    path = directory / entry.file_name
    if path.exists():
        verify(path, entry)
        return path

    print(f"Downloading {path.name}", flush=True)
    with TemporaryDirectory(dir=directory) as tmp:
        partial = Path(tmp) / path.name
        with urlopen(entry.url, timeout=120) as response, partial.open("wb") as output:
            shutil.copyfileobj(response, output)
        verify(partial, entry)
        partial.rename(path)
    return path


def rebuild_gold(db: duckdb.DuckDBPyConnection, files: list[Path], cfg: Config) -> None:
    """Write the rules of both Gold tables again in DuckDB. A shared helper would share its mistakes."""
    db.read_parquet([str(p) for p in files], union_by_name=True, filename=True).create_view("source_files")
    db.execute(f"""
        CREATE OR REPLACE TEMP VIEW trips AS
        SELECT * FROM source_files WHERE tpep_pickup_datetime >= TIMESTAMP '{cfg.start}'
    """)
    # Records with the same provider, times, zones and distance count as one ride. The file is part of the key, so
    # one file at a time is enough. Five refunds came in the next file, and ride_key.md shows them.
    ride = "VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, PULocationID, DOLocationID, trip_distance"
    db.execute("""
        CREATE OR REPLACE TEMP TABLE rides (
            pickup_month VARCHAR, fare_type VARCHAR, rides BIGINT, again BIGINT, amount_again DECIMAL(38,6)
        )
    """)
    for path in files:
        db.execute(
            f"""
            INSERT INTO rides
            WITH records AS (
                SELECT {ride}, payment_type IS NOT DISTINCT FROM 0 AS flex,
                       CAST(total_amount AS DECIMAL(18,6)) AS amount, NOT coalesce(total_amount < 0, false) AS charge
                FROM read_parquet($1)
                WHERE tpep_pickup_datetime >= TIMESTAMP '{cfg.start}'
            ), one_by_one AS (
                SELECT {ride}, bool_or(flex) AS flex_ride, count(*) FILTER (charge) AS charges,
                       sum(amount) FILTER (charge) AS charged,
                       coalesce(min(amount) FILTER (charge AND flex), min(amount) FILTER (charge)) AS first_charge
                FROM records
                GROUP BY ALL
            )
            SELECT strftime(tpep_pickup_datetime, '%Y-%m'), if(flex_ride, 'flex_fare', 'other'), count(*),
                   sum(greatest(charges - 1, 0)), sum(charged - first_charge) FILTER (charges > 1)
            FROM one_by_one
            GROUP BY 1, 2
            """,
            [str(path)],
        )
    db.execute("""
        CREATE OR REPLACE TEMP TABLE monthly_trips AS
        WITH records AS (
            SELECT strftime(tpep_pickup_datetime, '%Y-%m')                        AS pickup_month,
                   if(payment_type IS NOT DISTINCT FROM 0, 'flex_fare', 'other')  AS fare_type,
                   count(*)                                                       AS trips,
                   sum(CAST(total_amount AS DECIMAL(38,6)))                       AS total_amount,
                   count(*) FILTER (passenger_count > 0)                          AS trips_with_passenger_count,
                   coalesce(sum(passenger_count) FILTER (passenger_count > 0), 0)::BIGINT AS passengers,
                   count(*) FILTER (regexp_extract(filename, '(\\d{4}-\\d{2})\\.parquet$', 1)
                                    <> strftime(tpep_pickup_datetime, '%Y-%m'))   AS trips_from_other_files
            FROM trips
            GROUP BY 1, 2
        ), by_ride AS (
            SELECT pickup_month, fare_type, sum(rides)::BIGINT AS rides, sum(again)::BIGINT AS again,
                   sum(amount_again) AS amount_again
            FROM rides
            GROUP BY 1, 2
        )
        SELECT records.*, coalesce(rides, 0) AS rides, coalesce(again, 0) AS trips_recorded_twice,
               coalesce(amount_again, 0) AS amount_recorded_twice
        FROM records LEFT JOIN by_ride USING (pickup_month, fare_type)
    """)


def run_queries(files: list[Path], cfg: Config) -> dict:
    """Run the report SQL with DuckDB's month formatter."""
    results = {}
    with duckdb.connect() as db:
        rebuild_gold(db, files, cfg)
        for name, sql in load_queries(ROOT / "analysis/answers.sql").items():
            sql = sql.replace("{gold}", "trips").replace("{gold_monthly}", "monthly_trips")
            sql = sql.replace("{last_month}", cfg.months()[-1])
            sql = sql.replace("date_format(tpep_pickup_datetime, 'yyyy-MM')", "strftime(tpep_pickup_datetime, '%Y-%m')")
            rows = db.execute(sql)
            columns = [col[0] for col in rows.description]
            results[name] = [dict(zip(columns, row, strict=True)) for row in rows.fetchall()]
    return results


def references(results: dict, entries: list[ManifestEntry]) -> list[str]:
    """Write the lines of validation/reference.py."""
    months = results["months"]
    totals = {"file_rows": sum(entry.rows or 0 for entry in entries)}
    for name, column in (
        ("trips", "trips"),
        ("rides", "rides"),
        ("flex_fare", "flex_fare"),
        ("total_amount", "total_amount"),
        ("trips_with_passenger_count", "with_passenger_count"),
        ("passengers", "passengers"),
        ("trips_from_other_files", "from_other_files"),
        ("trips_recorded_twice", "recorded_twice"),
        ("amount_recorded_twice", "amount_recorded_twice"),
    ):
        totals[name] = sum(row[column] for row in months)
    return [f'"{name}": {value!r}' for name, value in totals.items()]


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--references", action="store_true", help="also print the totals of validation/reference.py")
    args = parser.parse_args(argv)
    cfg = load_config(ROOT / "config/sdp.json")
    entries = {entry.file_name: entry for entry in load_manifest(cfg.manifest)}
    cache = ROOT / "data"
    cache.mkdir(exist_ok=True)
    files = [local_file(entries[name], cache) for name in cfg.expected_files()]
    print(f"Verified {len(files)} Parquet files. Running DuckDB {duckdb.__version__}.")
    results = run_queries(files, cfg)
    approved = approved_files(cfg, list(entries.values()))
    gaps, changed_gaps = split_by_version(load_known_gaps(cfg.known_gaps), approved)
    lines = [*changed_gap_note(changed_gaps), *render_answers(results, gaps)]
    print("", *lines, sep="\n")
    if args.references:
        print(*references(results, [entries[name] for name in cfg.expected_files()]), sep="\n")
        print("versions:", versions_digest(approved))
    if failed := [name for name, ok in check_results(results).items() if not ok]:
        raise SystemExit(f"The recount disagrees with itself: {failed}")

    published = (ROOT / "analysis/answers.md").read_text(encoding="utf-8").splitlines()
    if different := [line for line in lines if line.startswith("|") and line not in published]:
        raise SystemExit("\n".join(["These lines are not in analysis/answers.md:", *different]))
    print("All tables match analysis/answers.md.")


if __name__ == "__main__":
    main()
