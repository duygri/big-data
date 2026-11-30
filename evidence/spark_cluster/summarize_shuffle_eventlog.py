"""Summarize real Spark task metrics for the latest shuffle demonstration."""

from __future__ import annotations

import csv
import json
from collections import defaultdict
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
EVIDENCE = ROOT / "evidence/spark_cluster"


def main() -> None:
    result = json.loads(
        (EVIDENCE / "two_worker_shuffle_result.json").read_text(encoding="utf-8")
    )
    app_id = str(result["application_id"])
    event_log = EVIDENCE / "eventlogs" / app_id
    if not event_log.exists():
        raise FileNotFoundError(f"Spark event log missing: {event_log}")

    metrics: dict[tuple[int, str, str], dict[str, int]] = defaultdict(
        lambda: {
            "tasks": 0,
            "input_bytes": 0,
            "shuffle_remote_read_bytes": 0,
            "shuffle_local_read_bytes": 0,
            "shuffle_write_bytes": 0,
        }
    )
    for line in event_log.open("r", encoding="utf-8"):
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        if event.get("Event") != "SparkListenerTaskEnd":
            continue
        task = event.get("Task Info") or {}
        task_metrics = event.get("Task Metrics") or {}
        input_metrics = task_metrics.get("Input Metrics") or {}
        shuffle_read = task_metrics.get("Shuffle Read Metrics") or {}
        shuffle_write = task_metrics.get("Shuffle Write Metrics") or {}
        key = (
            int(event.get("Stage ID", -1)),
            str(task.get("Executor ID", "unknown")),
            str(task.get("Host", "unknown")),
        )
        row = metrics[key]
        row["tasks"] += 1
        row["input_bytes"] += int(input_metrics.get("Bytes Read") or 0)
        row["shuffle_remote_read_bytes"] += int(
            shuffle_read.get("Remote Bytes Read") or 0
        )
        row["shuffle_local_read_bytes"] += int(
            shuffle_read.get("Local Bytes Read") or 0
        )
        row["shuffle_write_bytes"] += int(
            shuffle_write.get("Shuffle Bytes Written") or 0
        )

    rows = [
        {
            "stage_id": key[0],
            "executor_id": key[1],
            "host": key[2],
            **values,
        }
        for key, values in sorted(metrics.items())
    ]
    workers: dict[str, dict[str, int]] = {}
    for row in rows:
        host = str(row["host"])
        if host in {"unknown", "spark-client"}:
            continue
        worker = workers.setdefault(
            host,
            {
                "tasks": 0,
                "input_bytes": 0,
                "shuffle_remote_read_bytes": 0,
                "shuffle_local_read_bytes": 0,
                "shuffle_write_bytes": 0,
            },
        )
        for field in worker:
            worker[field] += int(row[field])

    totals = {
        field: sum(int(worker[field]) for worker in workers.values())
        for field in (
            "tasks",
            "input_bytes",
            "shuffle_remote_read_bytes",
            "shuffle_local_read_bytes",
            "shuffle_write_bytes",
        )
    }
    output = {
        "application_id": app_id,
        "application_name": "nyc-tlc-two-worker-shuffle-demo",
        "source_uri": result["source_uri"],
        "source_rows_with_pickup_zone": result["source_rows_with_pickup_zone"],
        "aggregated_zone_count": result["aggregated_zone_count"],
        "event_log": str(event_log.relative_to(ROOT)).replace("\\", "/"),
        "worker_count_seen_in_task_events": len(workers),
        "workers": workers,
        "totals": totals,
        "nontrivial_cross_worker_shuffle": totals["shuffle_remote_read_bytes"] >= 1_048_576,
        "stage_executor_metrics": rows,
    }
    (EVIDENCE / "two_worker_shuffle_metrics.json").write_text(
        json.dumps(output, indent=2), encoding="utf-8"
    )
    with (EVIDENCE / "two_worker_shuffle_stage_metrics.csv").open(
        "w", newline="", encoding="utf-8-sig"
    ) as stream:
        columns = [
            "stage_id",
            "executor_id",
            "host",
            "tasks",
            "input_bytes",
            "shuffle_remote_read_bytes",
            "shuffle_local_read_bytes",
            "shuffle_write_bytes",
        ]
        writer = csv.DictWriter(stream, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)
    print(json.dumps(output, indent=2))


if __name__ == "__main__":
    main()
