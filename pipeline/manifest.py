"""Build a truthful monthly source catalog from TLC files and project outputs."""

from __future__ import annotations

import csv
from datetime import date
from pathlib import Path
from typing import Mapping


TLC_TRIP_BASE = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
MASTER_RELATIVE_PATH = Path("artifacts/df_master_backtest_source.csv")
INGESTION_MANIFEST_CANDIDATES = (
    Path("artifacts/ingestion_manifest.csv"),
    Path("ingestion_manifest.csv"),
    Path("checkpoints_taxi/ingestion_manifest.csv"),
)
MANIFEST_FIELDS = (
    "month",
    "source_uri",
    "source_status",
    "size_bytes",
    "physical_rows",
    "sha256",
    "ingested_at_utc",
    "source_last_modified_utc",
    "metadata_collected_at_utc",
    "raw_retained",
    "metadata_origin",
)


def _month_sequence(start: str = "2016-01", end: str = "2026-09") -> list[str]:
    start_year, start_month = (int(part) for part in start.split("-"))
    end_year, end_month = (int(part) for part in end.split("-"))
    result: list[str] = []
    year, month = start_year, start_month
    while (year, month) <= (end_year, end_month):
        result.append(f"{year:04d}-{month:02d}")
        year, month = (year + 1, 1) if month == 12 else (year, month + 1)
    return result


EXPECTED_MONTHS = _month_sequence()


def read_csv_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    path = Path(path)
    if not path.is_file():
        raise FileNotFoundError(f"Required input artifact missing: {path}")
    with path.open("r", newline="", encoding="utf-8-sig") as source:
        reader = csv.DictReader(source)
        if not reader.fieldnames:
            raise ValueError(f"Input CSV has no header: {path}")
        rows = list(reader)
        return list(reader.fieldnames), rows


def read_monthly_master(project_root: Path) -> tuple[list[str], list[dict[str, str]]]:
    path = Path(project_root) / MASTER_RELATIVE_PATH
    columns, rows = read_csv_rows(path)
    required = {"ds", "file_rows_total", "n_trips", "sum_total", "revenue_per_trip"}
    missing = sorted(required.difference(columns))
    if missing:
        raise ValueError(f"{MASTER_RELATIVE_PATH.as_posix()} missing columns: {', '.join(missing)}")
    observed = []
    for row_number, row in enumerate(rows, start=2):
        try:
            month_date = date.fromisoformat(row["ds"][:10])
        except (TypeError, ValueError) as exc:
            raise ValueError(f"{MASTER_RELATIVE_PATH.as_posix()} row {row_number} has invalid ds: {row.get('ds')!r}") from exc
        if month_date.day != 1:
            raise ValueError(f"{MASTER_RELATIVE_PATH.as_posix()} row {row_number} ds must be the first day of a month.")
        observed.append(month_date.strftime("%Y-%m"))
        for field in ("file_rows_total", "n_trips", "sum_total", "revenue_per_trip"):
            try:
                value = float(row[field])
            except (TypeError, ValueError) as exc:
                raise ValueError(f"{MASTER_RELATIVE_PATH.as_posix()} row {row_number} has non-numeric {field}.") from exc
            if not (value >= 0 and value < float("inf")):
                raise ValueError(f"{MASTER_RELATIVE_PATH.as_posix()} row {row_number} has invalid {field}={row[field]!r}.")
    if observed != EXPECTED_MONTHS:
        raise ValueError(
            f"{MASTER_RELATIVE_PATH.as_posix()} must contain 129 consecutive months "
            f"from 2016-01 to 2026-09; found {len(observed)} rows "
            f"({observed[0] if observed else 'none'} to {observed[-1] if observed else 'none'})."
        )
    return columns, rows


def _find_ingestion_manifest(project_root: Path) -> Path | None:
    root = Path(project_root)
    return next((root / relative for relative in INGESTION_MANIFEST_CANDIDATES if (root / relative).is_file()), None)


def _read_observed_metadata(path: Path, master_by_month: Mapping[str, Mapping[str, str]]) -> dict[str, dict[str, str]]:
    columns, rows = read_csv_rows(path)
    required = {"month", "source_status", "physical_rows"}
    missing = sorted(required.difference(columns))
    if missing:
        raise ValueError(f"{path} missing columns: {', '.join(missing)}")
    observed: dict[str, dict[str, str]] = {}
    for row_number, row in enumerate(rows, start=2):
        month = row.get("month", "")[:7]
        if month not in master_by_month:
            raise ValueError(f"{path} row {row_number} has out-of-scope month: {month!r}")
        if month in observed:
            raise ValueError(f"{path} contains duplicate month: {month}")
        master_rows = master_by_month[month].get("file_rows_total", "")
        physical_rows = row.get("physical_rows", "")
        if physical_rows:
            try:
                observed_count = int(physical_rows)
                master_count = int(float(master_rows))
            except (TypeError, ValueError) as exc:
                raise ValueError(f"{path} has invalid physical_rows for {month}: {physical_rows!r}") from exc
            if observed_count != master_count:
                raise ValueError(
                    f"{path} physical_rows mismatch for {month}: "
                    f"manifest={physical_rows}, master={master_rows}."
                )
        source_uri = row.get("source_uri", "")
        expected_uri = TLC_TRIP_BASE.format(month=month)
        if source_uri and source_uri != expected_uri:
            raise ValueError(f"{path} source_uri is not the expected NYC TLC file for {month}.")
        observed[month] = row
    return observed


def load_or_build_manifest(project_root: Path) -> list[dict[str, str]]:
    """Read observed ingestion metadata, or derive honest legacy rows from master."""
    root = Path(project_root)
    _, master_rows = read_monthly_master(root)
    master_by_month = {row["ds"][:7]: row for row in master_rows}
    source_path = _find_ingestion_manifest(root)
    observed = _read_observed_metadata(source_path, master_by_month) if source_path else {}

    result: list[dict[str, str]] = []
    for month in EXPECTED_MONTHS:
        master = master_by_month[month]
        source_row = observed.get(month)
        has_observed_metadata = bool(
            source_row
            and source_row.get("source_status")
            and source_row.get("source_status") != "legacy_processed_metadata_only"
        )
        source_uri = (source_row or {}).get("source_uri") or TLC_TRIP_BASE.format(month=month)
        result.append({
            "month": month,
            "source_uri": source_uri,
            "source_status": (
                source_row.get("source_status", "") if has_observed_metadata
                else "legacy_processed_metadata_only"
            ),
            "size_bytes": (source_row or {}).get("size_bytes", "") if has_observed_metadata else "",
            "physical_rows": (source_row or {}).get("physical_rows", "") or master["file_rows_total"],
            "sha256": (source_row or {}).get("sha256", "") if has_observed_metadata else "",
            "ingested_at_utc": (source_row or {}).get("ingested_at_utc", "") if has_observed_metadata else "",
            "source_last_modified_utc": (source_row or {}).get("source_last_modified_utc", "") if has_observed_metadata else "",
            "metadata_collected_at_utc": (source_row or {}).get("metadata_collected_at_utc", "") if has_observed_metadata else "",
            "raw_retained": (source_row or {}).get("raw_retained", "false") or "false",
            "metadata_origin": (
                source_row.get("metadata_origin", "notebook_ingestion_manifest")
                if has_observed_metadata else "legacy_master_derived"
            ),
        })
    return result
