"""Evaluate a one-step rolling seasonal-naive baseline on the real NYC TLC master."""

from __future__ import annotations

import argparse
import csv
import json
import math
from datetime import date
from pathlib import Path
from statistics import mean
from typing import Iterable, Mapping


MASTER_FILE = "artifacts/df_master_backtest_source.csv"
BACKTEST_FILE = "artifacts/backtest-thuc-te-du-bao-36-thang.csv"
OUTPUT_FILE = "artifacts/rolling-seasonal-naive-comparison.csv"
METRICS_FILE = "artifacts/rolling-seasonal-naive-metrics.csv"
SUMMARY_FILE = "artifacts/rolling-seasonal-naive-summary.json"


def _read_csv(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", newline="", encoding="utf-8-sig") as source:
        reader = csv.DictReader(source)
        if not reader.fieldnames:
            raise ValueError(f"CSV has no header: {path}")
        return list(reader.fieldnames), list(reader)


def _write_csv(path: Path, rows: list[Mapping[str, object]]) -> None:
    if not rows:
        raise ValueError(f"Refusing to write an empty CSV: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8-sig") as output:
        writer = csv.DictWriter(output, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def _month(value: str) -> str:
    return date.fromisoformat(value[:10]).strftime("%Y-%m")


def _metric_row(actual: list[float], predicted: list[float]) -> dict[str, float]:
    if len(actual) != len(predicted) or not actual:
        raise ValueError("Metric arrays must have the same non-zero length.")
    errors = [y - yhat for y, yhat in zip(actual, predicted)]
    ape = [abs(error) / abs(y) * 100 for y, error in zip(actual, errors) if abs(y) > 1e-12]
    return {
        "RMSE": math.sqrt(mean(error * error for error in errors)),
        "MAE": mean(abs(error) for error in errors),
        "MAPE_pct": mean(ape),
    }


def _linear_percentile(values: list[float], percentile: float) -> float:
    """Match NumPy's default linear percentile interpolation without a dependency."""
    ordered = sorted(values)
    if not ordered:
        raise ValueError("Cannot calculate a percentile from an empty list.")
    rank = (len(ordered) - 1) * percentile / 100.0
    lower = math.floor(rank)
    upper = math.ceil(rank)
    if lower == upper:
        return ordered[lower]
    fraction = rank - lower
    return ordered[lower] * (1 - fraction) + ordered[upper] * fraction


def evaluate(project_root: Path) -> dict[str, Path]:
    root = Path(project_root)
    _, master_rows = _read_csv(root / MASTER_FILE)
    _, backtest_rows = _read_csv(root / BACKTEST_FILE)
    if len(master_rows) != 129 or len(backtest_rows) != 36:
        raise ValueError(
            f"Expected 129 master and 36 holdout rows; found {len(master_rows)} and {len(backtest_rows)}."
        )

    master_months = [_month(row["ds"]) for row in master_rows]
    if len(set(master_months)) != 129 or master_months[0] != "2016-01" or master_months[-1] != "2026-09":
        raise ValueError("Master must contain 129 unique consecutive months from 2016-01 through 2026-09.")
    master_by_month = {
        month: float(row["revenue_per_trip"])
        for month, row in zip(master_months, master_rows)
    }

    comparison: list[dict[str, object]] = []
    actual_usd: list[float] = []
    frozen_usd: list[float] = []
    rolling_usd: list[float] = []
    actual_total: list[float] = []
    prophet_trips: list[float] = []
    for row in backtest_rows:
        month = row["thang"][:7]
        year, month_number = (int(part) for part in month.split("-"))
        lag_month = f"{year - 1:04d}-{month_number:02d}"
        if lag_month not in master_by_month:
            raise ValueError(f"Missing observed 12-month lag for {month}: {lag_month}.")
        actual_per_trip = float(row["usd_moi_chuyen_thuc_te"])
        frozen_prediction = float(row["usd_moi_chuyen_du_bao_seasonal_naive"])
        rolling_prediction = master_by_month[lag_month]
        actual_revenue = float(row["tong_tien_thuc_te_usd"])
        predicted_trips = float(row["so_chuyen_du_bao_prophet"])
        rolling_total = predicted_trips * rolling_prediction
        frozen_total = float(row["tong_tien_du_bao_ket_hop_usd"])
        rolling_total_ape = abs(actual_revenue - rolling_total) / actual_revenue * 100
        frozen_total_ape = abs(actual_revenue - frozen_total) / actual_revenue * 100
        comparison.append({
            "month": month,
            "actual_usd_per_trip": actual_per_trip,
            "frozen_seasonal_naive_usd_per_trip": frozen_prediction,
            "rolling_seasonal_naive_usd_per_trip": rolling_prediction,
            "frozen_usd_per_trip_ape_pct": abs(actual_per_trip - frozen_prediction) / actual_per_trip * 100,
            "rolling_usd_per_trip_ape_pct": abs(actual_per_trip - rolling_prediction) / actual_per_trip * 100,
            "prophet_trips_forecast": predicted_trips,
            "actual_total_revenue_usd": actual_revenue,
            "frozen_combined_revenue_forecast_usd": frozen_total,
            "rolling_combined_revenue_forecast_usd": rolling_total,
            "frozen_combined_revenue_ape_pct": frozen_total_ape,
            "rolling_combined_revenue_ape_pct": rolling_total_ape,
        })
        actual_usd.append(actual_per_trip)
        frozen_usd.append(frozen_prediction)
        rolling_usd.append(rolling_prediction)
        actual_total.append(actual_revenue)
        prophet_trips.append(predicted_trips)

    calibration_count = 24
    if len(comparison) != 36:
        raise ValueError("The rolling comparison requires exactly 36 holdout months.")
    threshold = _linear_percentile(
        [float(row["rolling_combined_revenue_ape_pct"]) for row in comparison[:calibration_count]],
        95,
    )
    for row in comparison:
        row["rolling_walk_forward_p95_pct"] = threshold
        row["rolling_walk_forward_status"] = (
            "review_required"
            if float(row["rolling_combined_revenue_ape_pct"]) > threshold
            else "within_threshold"
        )

    rolling_trip_metrics = _metric_row(actual_usd, rolling_usd)
    frozen_trip_metrics = _metric_row(actual_usd, frozen_usd)
    metrics_rows: list[dict[str, object]] = []
    for name, predictions in (
        ("Frozen Seasonal Naive (open-loop)", frozen_usd),
        ("Rolling Seasonal Naive (one-step walk-forward)", rolling_usd),
    ):
        metric = _metric_row(actual_usd, predictions)
        pre = _metric_row(actual_usd[:15], predictions[:15])
        post = _metric_row(actual_usd[15:], predictions[15:])
        metrics_rows.append({
            "target": "revenue_per_trip",
            "model": name,
            **metric,
            "pre_fee_MAPE_pct": pre["MAPE_pct"],
            "post_fee_MAPE_pct": post["MAPE_pct"],
            "evaluation_method": "36-month open-loop" if name.startswith("Frozen") else "36 one-step forecasts; each step updates from observed actual t-12",
            "eligible_for_36_month_future_forecast": "yes" if name.startswith("Frozen") else "no; actuals unavailable",
        })

    rolling_total_errors = [float(row["rolling_combined_revenue_ape_pct"]) for row in comparison]
    frozen_total_errors = [float(row["frozen_combined_revenue_ape_pct"]) for row in comparison]
    flagged_months = [
        str(row["month"])
        for row in comparison[calibration_count:]
        if row["rolling_walk_forward_status"] == "review_required"
    ]
    flagged_focus = {
        str(row["month"]): {
            "frozen_total_ape_pct": float(row["frozen_combined_revenue_ape_pct"]),
            "rolling_total_ape_pct": float(row["rolling_combined_revenue_ape_pct"]),
            "rolling_p95_pct": threshold,
            "rolling_status": row["rolling_walk_forward_status"],
        }
        for row in comparison
        if str(row["month"]) in {"2025-10", "2025-11", "2025-12"}
    }
    summary = {
        "evaluation_scope": "36-month holdout, 2023-10 through 2026-09",
        "rolling_method": "Forecast each month from observed revenue_per_trip in month t-12, then move one month forward after actual is available.",
        "calibration_months": calibration_count,
        "rolling_total_revenue_p95_ape_pct": threshold,
        "rolling_flagged_months_after_calibration": flagged_months,
        "rolling_usd_per_trip_metrics": rolling_trip_metrics,
        "frozen_usd_per_trip_metrics": frozen_trip_metrics,
        "rolling_total_revenue_MAPE_pct": mean(rolling_total_errors),
        "frozen_total_revenue_MAPE_pct": mean(frozen_total_errors),
        "focus_months": flagged_focus,
        "interpretation": "Walk-forward results use actual t-12 for each step and cannot replace a fixed-origin 36-month forecast when future actuals are unknown.",
    }

    output = root / OUTPUT_FILE
    metrics = root / METRICS_FILE
    summary_path = root / SUMMARY_FILE
    _write_csv(output, comparison)
    _write_csv(metrics, metrics_rows)
    summary_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return {"comparison": output, "metrics": metrics, "summary": summary_path}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd())
    args = parser.parse_args()
    outputs = evaluate(args.root)
    for name, path in outputs.items():
        print(f"{name}: {path}")
    print((args.root / SUMMARY_FILE).read_text(encoding="utf-8"))


if __name__ == "__main__":
    main()
