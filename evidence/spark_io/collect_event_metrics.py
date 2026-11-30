"""Build a case table from SparkListener event logs and case result JSON files."""

from __future__ import annotations

import csv
import json
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
EVIDENCE = ROOT / "evidence/spark_io"
EVENTS = EVIDENCE / "events"


def collect_events(path: Path) -> dict[str, object]:
    app_id = path.name[:-11] if path.name.endswith(".inprogress") else path.name
    rows = 0
    input_bytes = 0
    shuffle_read = 0
    shuffle_write = 0
    executors: dict[str, dict[str, object]] = {}
    task_ends = 0
    with path.open("r", encoding="utf-8") as stream:
        for line in stream:
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            if event.get("Event") != "SparkListenerTaskEnd":
                continue
            task_ends += 1
            info = event.get("Task Info") or {}
            executor_id = str(info.get("Executor ID", "unknown"))
            host = str(info.get("Host", "unknown"))
            metrics = event.get("Task Metrics") or {}
            inp = (metrics.get("Input Metrics") or {}).get("Bytes Read", 0) or 0
            sh_read = metrics.get("Shuffle Read Metrics") or {}
            sh_write = metrics.get("Shuffle Write Metrics") or {}
            remote = sh_read.get("Remote Bytes Read", 0) or 0
            local = sh_read.get("Local Bytes Read", 0) or 0
            written = sh_write.get("Shuffle Bytes Written", 0) or 0
            input_bytes += int(inp)
            shuffle_read += int(remote) + int(local)
            shuffle_write += int(written)
            slot = executors.setdefault(
                executor_id,
                {"host": host, "task_end_events": 0, "input_bytes_read": 0, "shuffle_read_bytes": 0, "shuffle_write_bytes": 0},
            )
            slot["task_end_events"] = int(slot["task_end_events"]) + 1
            slot["input_bytes_read"] = int(slot["input_bytes_read"]) + int(inp)
            slot["shuffle_read_bytes"] = int(slot["shuffle_read_bytes"]) + int(remote) + int(local)
            slot["shuffle_write_bytes"] = int(slot["shuffle_write_bytes"]) + int(written)
    return {
        "application_id": app_id,
        "task_end_events": task_ends,
        "input_bytes_read": input_bytes,
        "shuffle_read_bytes": shuffle_read,
        "shuffle_write_bytes": shuffle_write,
        "executors_seen_in_task_events": executors,
    }


def main() -> None:
    result_files = sorted(EVIDENCE.glob("result_*.json"))
    cases: list[dict[str, object]] = []
    event_cache: dict[str, dict[str, object]] = {}
    for result_path in result_files:
        result = json.loads(result_path.read_text(encoding="utf-8"))
        plan_path = ROOT / str(result["explain_file"])
        plan_text = plan_path.read_text(encoding="utf-8")
        pushed_filter_line = next(
            (line for line in plan_text.splitlines() if "PushedFilters:" in line), ""
        )
        range_predicates_pushed = (
            "GreaterThanOrEqual(tpep_pickup_datetime" in pushed_filter_line
            and "Less" in pushed_filter_line
        )
        app_id = str(result["application_id"])
        event_path = EVENTS / app_id
        if not event_path.exists():
            event_path = EVENTS / f"{app_id}.inprogress"
        if not event_path.exists():
            raise FileNotFoundError(f"Spark event log missing for {app_id}")
        event = event_cache.setdefault(app_id, collect_events(event_path))
        cases.append(
            {
                "case": result["case"],
                "application_id": app_id,
                "source_bytes": result["source_bytes_on_disk"],
                "source_columns": result["source_column_count"],
                "selected_columns": result["selected_column_count"],
                "filter_pushdown_enabled": result["filter_pushdown_enabled"],
                "filter": result["filter"] or "none",
                "range_predicates_pushed": range_predicates_pushed,
                "rows_returned": result["row_count"],
                "input_bytes_read": event["input_bytes_read"],
                "shuffle_read_bytes": event["shuffle_read_bytes"],
                "shuffle_write_bytes": event["shuffle_write_bytes"],
                "task_end_events": event["task_end_events"],
                "executors": event["executors_seen_in_task_events"],
                "physical_plan": result["explain_file"],
            }
        )

    by_case = {str(row["case"]): row for row in cases}
    if "all-columns-no-pushdown" in by_case and "nine-columns-no-pushdown" in by_case:
        full = int(by_case["all-columns-no-pushdown"]["input_bytes_read"])
        projected = int(by_case["nine-columns-no-pushdown"]["input_bytes_read"])
        delta = full - projected
        comparison = {
            "baseline_case": "all-columns-no-pushdown",
            "compared_case": "nine-columns-no-pushdown",
            "bytes_difference": delta,
            "bytes_difference_pct_of_baseline": delta / full * 100 if full else None,
            "meaning": "Input Metrics.Bytes Read difference for a 19-column vs 9-column projection; filter pushdown disabled in both.",
        }
    else:
        comparison = None

    pushdown_comparisons = {}
    projection_baseline = by_case.get("nine-columns-no-pushdown")
    if projection_baseline:
        baseline_bytes = int(projection_baseline["input_bytes_read"])
        for case_name in ("nine-columns-month-pushdown", "nine-columns-day-pushdown"):
            case = by_case.get(case_name)
            if not case:
                continue
            bytes_read = int(case["input_bytes_read"])
            bytes_saved = baseline_bytes - bytes_read
            pushdown_comparisons[case_name] = {
                "baseline_case": "nine-columns-no-pushdown",
                "range_predicates_pushed": case["range_predicates_pushed"],
                "baseline_input_bytes": baseline_bytes,
                "filtered_input_bytes": bytes_read,
                "bytes_saved": bytes_saved,
                "bytes_saved_pct": bytes_saved / baseline_bytes * 100 if baseline_bytes else None,
                "baseline_rows": projection_baseline["rows_returned"],
                "filtered_rows": case["rows_returned"],
            }

    output = {
        "source": "NYC TLC yellow_tripdata_2019-01.parquet streamed to local MinIO",
        "source_size_bytes": 110439634,
        "source_columns": 19,
        "cluster": "Spark 3.5.7 standalone: 1 master, 2 workers, 1 executor core per worker",
        "metric_definition": "Sum of SparkListenerTaskEnd Task Metrics.Input Metrics.Bytes Read from actual event logs.",
        "cases_completed": len(cases),
        "cases": cases,
        "projection_comparison": comparison,
        "predicate_pushdown_comparison": pushdown_comparisons,
        "scope_note": "All four configurations completed on the same 2019-01 Parquet object. Month and day range filters appear in PushedFilters, but Spark Input Metrics show no additional byte reduction versus the unfiltered 9-column scan in this sample. This result is specific to this file and setup.",
    }
    (EVIDENCE / "io-byte-results.json").write_text(json.dumps(output, indent=2), encoding="utf-8")
    csv_path = EVIDENCE / "io-byte-results.csv"
    fieldnames = [
        "case", "application_id", "source_bytes", "source_columns", "selected_columns",
        "filter_pushdown_enabled", "filter", "range_predicates_pushed", "rows_returned", "input_bytes_read",
        "shuffle_read_bytes", "shuffle_write_bytes", "task_end_events", "physical_plan",
    ]
    with csv_path.open("w", newline="", encoding="utf-8-sig") as output_file:
        writer = csv.DictWriter(output_file, fieldnames=fieldnames)
        writer.writeheader()
        for case in cases:
            writer.writerow({key: case[key] for key in fieldnames})
    print(json.dumps(output, indent=2))


if __name__ == "__main__":
    main()
