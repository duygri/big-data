"""Reproduce the <=200-mile Tier A sensitivity audit on three real TLC samples.

Run from the repository root after installing DuckDB:
    python evidence/audit_trip_distance_200_sensitivity.py --data-dir ..\tmp\supplemental_report_evidence
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
from pathlib import Path

import duckdb


MONTHS = ("2016-01", "2019-01", "2025-12")
TIER_A_FILTER = "fare_amount > 0 AND total_amount > 0 AND total_amount < 1000 AND trip_distance >= 0"


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path("../tmp/supplemental_report_evidence"),
        help="Directory containing the three official TLC Parquet samples.",
    )
    parser.add_argument(
        "--manifest",
        type=Path,
        default=Path("artifacts/ingestion_manifest.csv"),
        help="Project manifest used to confirm each sample's SHA-256 and byte size.",
    )
    parser.add_argument(
        "--output-dir", type=Path, default=Path("evidence"), help="Evidence output directory."
    )
    args = parser.parse_args()
    data_dir = args.data_dir.resolve()
    manifest_path = args.manifest.resolve()
    output_dir = args.output_dir.resolve()

    with manifest_path.open(encoding="utf-8-sig", newline="") as source:
        manifest = {row["month"]: row for row in csv.DictReader(source)}

    records = []
    for month in MONTHS:
        path = data_dir / f"yellow_tripdata_{month}.parquet"
        if not path.is_file():
            raise FileNotFoundError(f"Missing sample file: {path}")
        file_hash = sha256(path)
        expected = manifest[month]
        file_bytes = path.stat().st_size
        if file_hash != expected["sha256"] or file_bytes != int(expected["size_bytes"]):
            raise ValueError(f"Manifest size/SHA-256 does not match {month} sample.")

        year, month_number = map(int, month.split("-"))
        lower = f"{year:04d}-{month_number:02d}-01 00:00:00"
        upper = f"{year + (month_number == 12):04d}-{month_number % 12 + 1:02d}-01 00:00:00"
        parquet = str(path).replace("'", "''")
        result = duckdb.connect(database=":memory:")
        try:
            row = result.execute(
                f"""
                WITH in_month AS (
                    SELECT * FROM read_parquet('{parquet}')
                    WHERE tpep_pickup_datetime >= TIMESTAMP '{lower}'
                      AND tpep_pickup_datetime < TIMESTAMP '{upper}'
                ), tier_a AS (
                    SELECT * FROM in_month WHERE {TIER_A_FILTER}
                )
                SELECT
                    (SELECT COUNT(*) FROM read_parquet('{parquet}')) AS physical_rows,
                    (SELECT COUNT(*) FROM in_month) AS in_month_rows,
                    (SELECT COUNT(*) FROM tier_a) AS tier_a_rows,
                    COUNT(*) FILTER (WHERE trip_distance > 200) AS over_200_rows,
                    MAX(trip_distance) AS max_tier_a_distance_miles
                FROM tier_a
                """
            ).fetchone()
        finally:
            result.close()

        physical_rows, in_month_rows, tier_a_rows, over_200_rows, max_distance = row
        records.append(
            {
                "month": month,
                "file": path.name,
                "size_bytes": file_bytes,
                "sha256": file_hash,
                "manifest_match": True,
                "physical_rows": int(physical_rows),
                "in_month_rows": int(in_month_rows),
                "tier_a_rows_current": int(tier_a_rows),
                "tier_a_over_200_miles": int(over_200_rows),
                "over_200_share_of_tier_a_pct": float(over_200_rows / tier_a_rows * 100),
                "tier_a_rows_if_max_200": int(tier_a_rows - over_200_rows),
                "max_current_tier_a_distance_miles": float(max_distance),
            }
        )

    output_dir.mkdir(parents=True, exist_ok=True)
    csv_path = output_dir / "tier_a_distance_200_sensitivity.csv"
    with csv_path.open("w", encoding="utf-8-sig", newline="") as target:
        writer = csv.DictWriter(target, fieldnames=list(records[0]))
        writer.writeheader()
        writer.writerows(records)
    json_path = output_dir / "tier_a_distance_200_sensitivity.json"
    json_path.write_text(
        json.dumps(
            {
                "scope": "three sample months only; not a change to production Tier A",
                "method": "DuckDB reads the official Parquet samples and counts the first row population after the half-open month filter.",
                "tier_a_filter": TIER_A_FILTER,
                "hypothetical_rule": "trip_distance <= 200 miles, applied after the existing Tier A filter",
                "duckdb_version": duckdb.__version__,
                "manifest": str(args.manifest),
                "manifest_sha256": sha256(manifest_path),
                "results": records,
            },
            ensure_ascii=False,
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    print(f"DuckDB {duckdb.__version__}; wrote {csv_path} and {json_path}")
    for record in records:
        print(
            record["month"],
            record["physical_rows"],
            record["tier_a_rows_current"],
            record["tier_a_over_200_miles"],
            f"{record['over_200_share_of_tier_a_pct']:.8f}%",
            record["tier_a_rows_if_max_200"],
            record["max_current_tier_a_distance_miles"],
        )


if __name__ == "__main__":
    main()
