"""Derive a human review queue from real backtest and forecast CSVs."""

from __future__ import annotations

import csv
import math
import os
from dataclasses import asdict, dataclass
from datetime import date
from pathlib import Path
from typing import Mapping, Sequence

from .manifest import read_csv_rows


APE_TOLERANCE_PP = 1e-6
BACKTEST_FILE = "backtest-thuc-te-du-bao-36-thang.csv"
FORECAST_FILE = "forecast-36-months.csv"
QUEUE_COLUMNS = (
    "dataset_role",
    "month",
    "actual_total_revenue_usd",
    "forecast_total_revenue_usd",
    "actual_trips",
    "forecast_trips",
    "actual_usd_per_trip",
    "forecast_usd_per_trip",
    "ape_pct",
    "threshold_pct",
    "calibration_period",
    "holdout_period",
    "status",
    "alert",
    "review_action",
    "source_file",
)


@dataclass(frozen=True)
class DecisionSummary:
    calibration_months: int
    holdout_months: int
    p95_total_revenue_ape_pct: float
    flagged_months: tuple[str, ...]
    output_path: Path

    def to_dict(self) -> dict[str, object]:
        values = asdict(self)
        values["flagged_months"] = list(self.flagged_months)
        values["output_path"] = str(self.output_path)
        return values


def _month(value: str, source: str, row_number: int) -> str:
    try:
        month_value = value[:10]
        if len(month_value) == 7:
            month_value = f"{month_value}-01"
        parsed = date.fromisoformat(month_value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{source} row {row_number} has invalid month: {value!r}") from exc
    if parsed.day != 1:
        raise ValueError(f"{source} row {row_number} month must be the first day of the month: {value!r}")
    return parsed.strftime("%Y-%m")


def _number(row: Mapping[str, str], key: str, source: str, row_number: int) -> float:
    try:
        value = float(row[key])
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError(f"{source} row {row_number} has invalid numeric {key}.") from exc
    if not math.isfinite(value):
        raise ValueError(f"{source} row {row_number} has non-finite {key}.")
    return value


def _validate_columns(columns: Sequence[str], required: set[str], relative_path: str) -> None:
    missing = sorted(required.difference(columns))
    if missing:
        raise ValueError(f"artifacts/{relative_path} missing columns: {', '.join(missing)}")


def _month_range(start: str, count: int) -> list[str]:
    year, month = (int(part) for part in start.split("-"))
    values = []
    for _ in range(count):
        values.append(f"{year:04d}-{month:02d}")
        year, month = (year + 1, 1) if month == 12 else (year, month + 1)
    return values


def _linear_percentile(values: Sequence[float], percentile: float) -> float:
    if not values:
        raise ValueError("Cannot calculate a percentile without calibration values.")
    ordered = sorted(values)
    rank = (len(ordered) - 1) * percentile
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return ordered[low]
    fraction = rank - low
    return ordered[low] + (ordered[high] - ordered[low]) * fraction


def _validate_backtest(rows: Sequence[Mapping[str, str]], columns: Sequence[str], calibration_months: int) -> tuple[list[dict[str, object]], float, list[str]]:
    relative_path = BACKTEST_FILE
    required = {
        "thang",
        "so_chuyen_thuc_te",
        "so_chuyen_du_bao_prophet",
        "so_chuyen_du_bao_seasonal_naive",
        "usd_moi_chuyen_thuc_te",
        "usd_moi_chuyen_du_bao_prophet",
        "usd_moi_chuyen_du_bao_seasonal_naive",
        "tong_tien_thuc_te_usd",
        "tong_tien_du_bao_ket_hop_usd",
        "tong_tien_ape_ket_hop_pct",
    }
    _validate_columns(columns, required, relative_path)
    if len(rows) != 36:
        raise ValueError(f"artifacts/{relative_path} must contain 36 backtest rows; found {len(rows)}.")
    if not 0 < calibration_months < len(rows):
        raise ValueError("Calibration months must be between 1 and 35 for this 36-month backtest.")

    months = [_month(row["thang"], relative_path, index + 2) for index, row in enumerate(rows)]
    expected = _month_range("2023-10", 36)
    if months != expected:
        raise ValueError(
            f"artifacts/{relative_path} must be 36 consecutive months from 2023-10 to 2026-09; "
            f"found {months[0]} to {months[-1]} or a month gap."
        )

    prepared: list[dict[str, object]] = []
    apes: list[float] = []
    for index, row in enumerate(rows, start=2):
        month = _month(row["thang"], relative_path, index)
        actual_revenue = _number(row, "tong_tien_thuc_te_usd", relative_path, index)
        forecast_revenue = _number(row, "tong_tien_du_bao_ket_hop_usd", relative_path, index)
        if actual_revenue <= 0 or forecast_revenue < 0:
            raise ValueError(f"artifacts/{relative_path} row {index} has non-positive actual or negative forecast revenue.")
        ape = abs(actual_revenue - forecast_revenue) / actual_revenue * 100.0
        stored_ape = _number(row, "tong_tien_ape_ket_hop_pct", relative_path, index)
        if abs(ape - stored_ape) > APE_TOLERANCE_PP:
            raise ValueError(
                f"artifacts/{relative_path} APE mismatch for {month}: "
                f"recomputed={ape:.12f}%, stored={stored_ape:.12f}%, "
                f"tolerance={APE_TOLERANCE_PP:g} percentage points."
            )
        apes.append(ape)
        prepared.append({
            "month": month,
            "actual_revenue": actual_revenue,
            "forecast_revenue": forecast_revenue,
            "actual_trips": int(_number(row, "so_chuyen_thuc_te", relative_path, index)),
            "forecast_trips": _number(row, "so_chuyen_du_bao_prophet", relative_path, index),
            "actual_usd_per_trip": _number(row, "usd_moi_chuyen_thuc_te", relative_path, index),
            "forecast_usd_per_trip": _number(row, "usd_moi_chuyen_du_bao_seasonal_naive", relative_path, index),
            "ape": ape,
        })

    return prepared, _linear_percentile(apes[:calibration_months], 0.95), months


def _validate_forecast(rows: Sequence[Mapping[str, str]], columns: Sequence[str]) -> list[dict[str, object]]:
    required = {
        "ds",
        "n_trips_forecast",
        "n_trips_lower_95",
        "n_trips_upper_95",
        "revenue_per_trip_forecast",
        "revenue_per_trip_lower_95",
        "revenue_per_trip_upper_95",
        "total_revenue_forecast",
    }
    _validate_columns(columns, required, FORECAST_FILE)
    if len(rows) != 36:
        raise ValueError(f"artifacts/{FORECAST_FILE} must contain 36 forecast rows; found {len(rows)}.")
    months = [_month(row["ds"], FORECAST_FILE, index + 2) for index, row in enumerate(rows)]
    expected = _month_range("2026-10", 36)
    if months != expected:
        raise ValueError(
            f"artifacts/{FORECAST_FILE} must contain 36 consecutive months from 2026-10 to 2029-09; "
            f"found {months[0]} to {months[-1]} or a month gap."
        )

    result = []
    for index, row in enumerate(rows, start=2):
        month = months[index - 2]
        trips = _number(row, "n_trips_forecast", FORECAST_FILE, index)
        trips_lower = _number(row, "n_trips_lower_95", FORECAST_FILE, index)
        trips_upper = _number(row, "n_trips_upper_95", FORECAST_FILE, index)
        revenue_per_trip = _number(row, "revenue_per_trip_forecast", FORECAST_FILE, index)
        revenue_lower = _number(row, "revenue_per_trip_lower_95", FORECAST_FILE, index)
        revenue_upper = _number(row, "revenue_per_trip_upper_95", FORECAST_FILE, index)
        revenue_total = _number(row, "total_revenue_forecast", FORECAST_FILE, index)
        if not (0 <= trips_lower <= trips <= trips_upper):
            raise ValueError(f"artifacts/{FORECAST_FILE} has invalid trips interval for {month}.")
        if not (0 <= revenue_lower <= revenue_per_trip <= revenue_upper):
            raise ValueError(f"artifacts/{FORECAST_FILE} has invalid USD/trip interval for {month}.")
        if revenue_total < 0:
            raise ValueError(f"artifacts/{FORECAST_FILE} has negative total revenue forecast for {month}.")
        result.append({
            "month": month,
            "forecast_revenue": revenue_total,
            "forecast_trips": trips,
            "forecast_usd_per_trip": revenue_per_trip,
        })
    return result


def _atomic_write_queue(path: Path, rows: Sequence[Mapping[str, object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".part")
    try:
        with temporary.open("w", newline="", encoding="utf-8") as output:
            writer = csv.DictWriter(output, fieldnames=list(QUEUE_COLUMNS), extrasaction="raise")
            writer.writeheader()
            writer.writerows(rows)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary, path)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise


def build_review_queue(
    backtest_csv: Path,
    forecast_csv: Path,
    output_csv: Path,
    calibration_months: int = 24,
) -> DecisionSummary:
    """Calibrate P95 on early backtest months, flag later errors, and queue forecasts."""
    backtest_columns, backtest_rows = read_csv_rows(Path(backtest_csv))
    forecast_columns, forecast_rows = read_csv_rows(Path(forecast_csv))
    prepared, threshold, months = _validate_backtest(backtest_rows, backtest_columns, calibration_months)
    future = _validate_forecast(forecast_rows, forecast_columns)
    holdout_months = len(prepared) - calibration_months
    calibration_period = f"{months[0]} to {months[calibration_months - 1]}"
    holdout_period = f"{months[calibration_months]} to {months[-1]}"

    queue_rows: list[dict[str, object]] = []
    flagged_months: list[str] = []
    for index, row in enumerate(prepared):
        is_calibration = index < calibration_months
        flagged = not is_calibration and float(row["ape"]) > threshold
        if flagged:
            flagged_months.append(str(row["month"]))
        if is_calibration:
            status = "calibration_reference"
            action = "Dùng để hiệu chỉnh ngưỡng; không phải tháng đánh giá ngoài mẫu."
        elif flagged:
            status = "review_required"
            action = "Đối chiếu chất lượng actual và dự báo, xem xét bối cảnh; người phụ trách quyết định bước tiếp theo."
        else:
            status = "within_threshold"
            action = "Không vượt ngưỡng rà soát; tiếp tục theo dõi."
        queue_rows.append({
            "dataset_role": "backtest",
            "month": row["month"],
            "actual_total_revenue_usd": row["actual_revenue"],
            "forecast_total_revenue_usd": row["forecast_revenue"],
            "actual_trips": row["actual_trips"],
            "forecast_trips": row["forecast_trips"],
            "actual_usd_per_trip": row["actual_usd_per_trip"],
            "forecast_usd_per_trip": row["forecast_usd_per_trip"],
            "ape_pct": row["ape"],
            "threshold_pct": threshold,
            "calibration_period": calibration_period,
            "holdout_period": holdout_period,
            "status": status,
            "alert": str(flagged).lower(),
            "review_action": action,
            "source_file": BACKTEST_FILE,
        })

    for row in future:
        queue_rows.append({
            "dataset_role": "future_forecast",
            "month": row["month"],
            "actual_total_revenue_usd": "",
            "forecast_total_revenue_usd": row["forecast_revenue"],
            "actual_trips": "",
            "forecast_trips": row["forecast_trips"],
            "actual_usd_per_trip": "",
            "forecast_usd_per_trip": row["forecast_usd_per_trip"],
            "ape_pct": "",
            "threshold_pct": threshold,
            "calibration_period": calibration_period,
            "holdout_period": holdout_period,
            "status": "forecast_pending_actual",
            "alert": "false",
            "review_action": "Chờ TLC công bố actual; tính APE tổng tiền và so với ngưỡng, sau đó người phụ trách xem xét.",
            "source_file": FORECAST_FILE,
        })

    output_path = Path(output_csv)
    _atomic_write_queue(output_path, queue_rows)
    return DecisionSummary(
        calibration_months=calibration_months,
        holdout_months=holdout_months,
        p95_total_revenue_ape_pct=threshold,
        flagged_months=tuple(flagged_months),
        output_path=output_path,
    )
