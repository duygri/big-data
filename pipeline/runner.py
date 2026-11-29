"""Orchestrate validation, storage, decisions, and offline dashboard generation."""

from __future__ import annotations

import json
import math
import os
import shutil
import tempfile
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Sequence

from .dashboard import build_dashboard
from .decisions import BACKTEST_FILE, FORECAST_FILE, DecisionSummary, build_review_queue
from .manifest import (
    INGESTION_MANIFEST_CANDIDATES,
    MASTER_RELATIVE_PATH,
    load_or_build_manifest,
    read_csv_rows,
    read_monthly_master,
)
from .storage import ANALYTICS_FILES, MODEL_FILES, materialize_storage_layers


@dataclass(frozen=True)
class PipelineRunSummary:
    manifest_rows: int
    master_rows: int
    backtest_rows: int
    forecast_rows: int
    threshold_pct: float
    flagged_months: tuple[str, ...]
    dashboard_path: Path
    output_paths: tuple[Path, ...]

    def to_dict(self) -> dict[str, object]:
        values = asdict(self)
        values["flagged_months"] = list(self.flagged_months)
        values["dashboard_path"] = str(self.dashboard_path)
        values["output_paths"] = [str(path) for path in self.output_paths]
        return values


def _validate_backtest_actuals(project_root: Path) -> tuple[int, int]:
    _, master_rows = read_monthly_master(project_root)
    master_by_month = {row["ds"][:7]: row for row in master_rows}
    backtest_path = project_root / "artifacts" / BACKTEST_FILE
    _, backtest_rows = read_csv_rows(backtest_path)
    for index, row in enumerate(backtest_rows, start=2):
        month = row.get("thang", "")[:7]
        master = master_by_month.get(month)
        if master is None:
            raise ValueError(f"artifacts/{BACKTEST_FILE} row {index} month {month!r} is outside the 129-month master.")
        try:
            trips_actual = int(float(row["so_chuyen_thuc_te"]))
            trips_master = int(float(master["n_trips"]))
            revenue_actual = float(row["tong_tien_thuc_te_usd"])
            revenue_master = float(master["sum_total"])
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError(f"artifacts/{BACKTEST_FILE} row {index} has invalid actual values for {month}.") from exc
        if not (math.isfinite(revenue_actual) and math.isfinite(revenue_master)):
            raise ValueError(f"artifacts/{BACKTEST_FILE} row {index} has non-finite actual revenue for {month}.")
        if trips_actual != trips_master:
            raise ValueError(
                f"Backtest actual trips mismatch for {month}: "
                f"backtest={trips_actual}, master={trips_master}."
            )
        tolerance_usd = max(0.01, abs(revenue_master) * 1e-12)
        if abs(revenue_actual - revenue_master) > tolerance_usd:
            raise ValueError(
                f"Backtest actual revenue mismatch for {month}: "
                f"backtest={revenue_actual:.8f} USD, master={revenue_master:.8f} USD, "
                f"tolerance={tolerance_usd:.8f} USD."
            )
    return len(master_rows), len(backtest_rows)


def _copy_input_artifacts(project_root: Path, stage_root: Path) -> None:
    source_dir = project_root / "artifacts"
    stage_artifacts = stage_root / "artifacts"
    stage_artifacts.mkdir(parents=True, exist_ok=True)
    required = [MASTER_RELATIVE_PATH.name]
    required.extend(filename for filename, _ in ANALYTICS_FILES.values())
    required.extend(filename for filename, _ in MODEL_FILES.values())
    for filename in required:
        source = source_dir / filename
        if not source.is_file():
            raise FileNotFoundError(f"Required input artifact missing: artifacts/{filename}")
        shutil.copy2(source, stage_artifacts / filename)

    for relative in INGESTION_MANIFEST_CANDIDATES:
        candidate = project_root / relative
        if candidate.is_file():
            shutil.copy2(candidate, stage_artifacts / "ingestion_manifest.csv")
            break


def _write_summary(path: Path, payload: dict[str, object]) -> None:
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


def _promote_generated_files(stage_root: Path, project_root: Path) -> tuple[Path, ...]:
    staged = [path for base in (stage_root / "data", stage_root / "dashboard") for path in base.rglob("*") if path.is_file()]
    promoted: list[Path] = []
    for source in sorted(staged):
        relative = source.relative_to(stage_root)
        destination = project_root / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        temporary = destination.with_name(destination.name + ".part")
        try:
            shutil.copyfile(source, temporary)
            os.replace(temporary, destination)
        except Exception:
            temporary.unlink(missing_ok=True)
            raise
        promoted.append(destination)
    return tuple(promoted)


def build_pipeline(project_root: Path) -> PipelineRunSummary:
    """Build all outputs only after the source, model, and dashboard data validate."""
    root = Path(project_root).expanduser().resolve()
    if not root.is_dir():
        raise FileNotFoundError(f"Project root does not exist: {root}")

    manifest = load_or_build_manifest(root)
    master_count, backtest_count = _validate_backtest_actuals(root)

    with tempfile.TemporaryDirectory(prefix="nyc_tlc_pipeline_") as temporary:
        stage_root = Path(temporary)
        _copy_input_artifacts(root, stage_root)
        stage_manifest = load_or_build_manifest(stage_root)
        materialize_storage_layers(stage_root, stage_manifest)
        forecast_columns, forecast_rows = read_csv_rows(stage_root / "artifacts" / FORECAST_FILE)
        if not forecast_columns:
            raise ValueError(f"artifacts/{FORECAST_FILE} has no columns.")
        decision_path = stage_root / "data/gold/decision/monthly_review_queue.csv"
        decision_summary: DecisionSummary = build_review_queue(
            stage_root / "artifacts" / BACKTEST_FILE,
            stage_root / "artifacts" / FORECAST_FILE,
            decision_path,
        )
        dashboard_stage_path = stage_root / "dashboard/index.html"
        build_dashboard(stage_root / "data", dashboard_stage_path)

        staged_outputs = [
            path for base in (stage_root / "data", stage_root / "dashboard")
            for path in base.rglob("*") if path.is_file()
        ]
        summary_json_stage = stage_root / "data/pipeline_run_summary.json"
        expected_outputs = tuple(sorted(
            [root / path.relative_to(stage_root) for path in staged_outputs]
            + [root / "data/pipeline_run_summary.json"]
        ))
        summary = PipelineRunSummary(
            manifest_rows=len(stage_manifest),
            master_rows=master_count,
            backtest_rows=backtest_count,
            forecast_rows=len(forecast_rows),
            threshold_pct=decision_summary.p95_total_revenue_ape_pct,
            flagged_months=decision_summary.flagged_months,
            dashboard_path=root / "dashboard/index.html",
            output_paths=expected_outputs,
        )
        _write_summary(summary_json_stage, summary.to_dict())
        promoted_paths = _promote_generated_files(stage_root, root)

    output_paths = tuple(sorted(set(promoted_paths)))
    return PipelineRunSummary(
        manifest_rows=summary.manifest_rows,
        master_rows=summary.master_rows,
        backtest_rows=summary.backtest_rows,
        forecast_rows=summary.forecast_rows,
        threshold_pct=summary.threshold_pct,
        flagged_months=summary.flagged_months,
        dashboard_path=summary.dashboard_path,
        output_paths=output_paths,
    )


def run_cli(argv: Sequence[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="Build the NYC TLC source-to-action project outputs.")
    parser.add_argument(
        "--root",
        type=Path,
        default=Path(__file__).resolve().parent.parent,
        help="Project folder containing artifacts/ (defaults to this script's parent project).",
    )
    args = parser.parse_args(argv)
    try:
        summary = build_pipeline(args.root)
    except (FileNotFoundError, ValueError, OSError) as exc:
        parser.exit(2, f"Pipeline failed: {exc}\n")
    print(json.dumps(summary.to_dict(), ensure_ascii=False, indent=2))
    return 0
