"""Summarize Spark task Input Metrics.Bytes Read from real event logs."""

from __future__ import annotations

import json
import sys
from pathlib import Path


def summarize(event_dir: Path) -> dict[str, dict[str, int]]:
    totals: dict[str, int] = {}
    for path in event_dir.rglob("*"):
        if not path.is_file() or path.name.endswith(".crc"):
            continue
        app_id = path.name[6:] if path.name.startswith("local-") else path.name
        total = 0
        task_count = 0
        with path.open("r", encoding="utf-8") as stream:
            for line in stream:
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if event.get("Event") != "SparkListenerTaskEnd":
                    continue
                metrics = event.get("Task Metrics") or {}
                input_metrics = metrics.get("Input Metrics") or {}
                total += int(input_metrics.get("Bytes Read") or 0)
                task_count += 1
        totals[app_id] = {"input_bytes_read": total, "task_end_events": task_count}
    return totals


if __name__ == "__main__":
    root = Path(sys.argv[1] if len(sys.argv) > 1 else "evidence/spark_io/events")
    print(json.dumps(summarize(root), indent=2))
