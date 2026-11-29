"""Validate source CSVs and materialize the project's Bronze/Silver/Gold layers."""

from __future__ import annotations

import csv
import json
import os
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Mapping, Sequence

from .manifest import MANIFEST_FIELDS, read_csv_rows, read_monthly_master


ANALYTICS_FILES = {
    "annual_card_tip_rate": ("annual-card-tip-rate.csv", {"year", "n_card", "sum_tip_card", "sum_fare_card", "tip_rate_pct"}),
    "hourly_weekday_weekend": ("hourly-weekday-weekend.csv", {"hour", "day_type", "tier_b_trips", "calendar_days", "trips_per_day"}),
    "top_pickup_zones": ("top-10-pickup-zones.csv", {"pulocationid", "trips", "Borough", "Zone", "share_pct", "zone_label"}),
}
MODEL_FILES = {
    "backtest": (
        "backtest-thuc-te-du-bao-36-thang.csv",
        {"thang", "so_chuyen_thuc_te", "tong_tien_thuc_te_usd", "tong_tien_du_bao_ket_hop_usd", "tong_tien_ape_ket_hop_pct"},
    ),
    "backtest_metrics": ("backtest-metrics.csv", {"target", "model", "RMSE", "MAE", "MAPE_pct"}),
    "forecast": (
        "forecast-36-months.csv",
        {"ds", "n_trips_forecast", "n_trips_lower_95", "n_trips_upper_95", "revenue_per_trip_forecast", "revenue_per_trip_lower_95", "revenue_per_trip_upper_95", "total_revenue_forecast"},
    ),
}


def _load_validated_artifact(artifact_root: Path, filename: str, required_columns: set[str]) -> tuple[list[str], list[dict[str, str]]]:
    path = artifact_root / filename
    columns, rows = read_csv_rows(path)
    missing = sorted(required_columns.difference(columns))
    if missing:
        raise ValueError(f"artifacts/{filename} missing columns: {', '.join(missing)}")
    if not rows:
        raise ValueError(f"artifacts/{filename} has no data rows.")
    return columns, rows


def _atomic_write_csv(path: Path, columns: Sequence[str], rows: Sequence[Mapping[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".part")
    try:
        with temporary.open("w", newline="", encoding="utf-8") as output:
            writer = csv.DictWriter(output, fieldnames=list(columns), extrasaction="raise")
            writer.writeheader()
            writer.writerows(rows)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary, path)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise


def _atomic_write_json(path: Path, payload: Mapping[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".part")
    try:
        with temporary.open("w", encoding="utf-8") as output:
            json.dump(payload, output, ensure_ascii=False, indent=2, allow_nan=False)
            output.write("\n")
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary, path)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise


def materialize_storage_layers(project_root: Path, manifest: Sequence[Mapping[str, str]]) -> dict[str, Path]:
    """Validate every source artifact before writing any Bronze/Silver/Gold file."""
    root = Path(project_root)
    artifact_root = root / "artifacts"
    master_columns, master_rows = read_monthly_master(root)
    if len(manifest) != len(master_rows):
        raise ValueError(f"Source manifest has {len(manifest)} rows; master has {len(master_rows)} months.")

    analytics_inputs = {
        key: _load_validated_artifact(artifact_root, filename, fields)
        for key, (filename, fields) in ANALYTICS_FILES.items()
    }
    model_inputs = {
        key: _load_validated_artifact(artifact_root, filename, fields)
        for key, (filename, fields) in MODEL_FILES.items()
    }

    expected_months = [row["ds"][:7] for row in master_rows]
    if [row.get("month") for row in manifest] != expected_months:
        raise ValueError("Source manifest month order does not match the 129-month master.")
    for row in manifest:
        missing = sorted(set(MANIFEST_FIELDS).difference(row))
        if missing:
            raise ValueError(f"Source manifest row {row.get('month', '?')} missing fields: {', '.join(missing)}")

    # Validate the complete input set before creating output folders.
    planned: list[tuple[Path, list[str], list[dict[str, str]]]] = []
    bronze_columns = list(MANIFEST_FIELDS)
    planned.append((root / "data/bronze/source_manifest.csv", bronze_columns, [dict(row) for row in manifest]))
    planned.append((root / "data/silver/monthly_master.csv", master_columns, master_rows))
    for key, (filename, _) in ANALYTICS_FILES.items():
        columns, rows = analytics_inputs[key]
        planned.append((root / "data/gold/analytics" / filename, columns, rows))
    for key, (filename, _) in MODEL_FILES.items():
        columns, rows = model_inputs[key]
        planned.append((root / "data/gold/models" / filename, columns, rows))

    origins = Counter(row["metadata_origin"] for row in manifest)
    generated_at = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    run_manifest = {
        "generated_at_utc": generated_at,
        "execution_environment": "Colab CLI or optional local Python CLI",
        "source_master": MASTER_SOURCE_PATH,
        "master_months": len(master_rows),
        "source_manifest_rows": len(manifest),
        "source_metadata_origins": dict(sorted(origins.items())),
        "raw_parquet_retained_in_project": False,
        "raw_parquet_note": "Raw TLC Parquet remains a remote source; legacy local outputs do not include it.",
        "source_catalog_path": "data/bronze/source_manifest.csv",
    }
    run_manifest_path = root / "data/run_manifest.json"

    for output_path, columns, rows in planned:
        _atomic_write_csv(output_path, columns, rows)
    _atomic_write_json(run_manifest_path, run_manifest)

    output_paths = {"run_manifest": run_manifest_path}
    for output_path, _, _ in planned:
        key = str(output_path.relative_to(root)).replace("\\", "/")
        output_paths[key] = output_path
    return output_paths


MASTER_SOURCE_PATH = "artifacts/df_master_backtest_source.csv"
