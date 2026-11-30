"""Check Prometheus targets from a container on the Spark Compose network."""

from __future__ import annotations

import argparse
import json
import sys
from urllib.request import urlopen


PROMETHEUS_TARGETS_URL = "http://prometheus:9090/api/v1/targets"
EXPECTED_TARGET_COUNTS = {"spark-master": 1, "spark-workers": 2, "spark-driver": 1}


def validate_targets(active_targets: list[dict], expected_driver_state: str) -> dict[str, int | str]:
    if expected_driver_state not in {"active", "inactive"}:
        raise ValueError("expected_driver_state must be active or inactive")

    grouped: dict[str, list[dict]] = {job: [] for job in EXPECTED_TARGET_COUNTS}
    for target in active_targets:
        job = target.get("labels", {}).get("job")
        if job in grouped:
            grouped[job].append(target)

    for job, expected_count in EXPECTED_TARGET_COUNTS.items():
        actual_count = len(grouped[job])
        if actual_count != expected_count:
            raise ValueError(f"{job}: expected {expected_count} target(s), found {actual_count}")

    for job in ("spark-master", "spark-workers"):
        down = [target for target in grouped[job] if target.get("health") != "up"]
        if down:
            instances = ", ".join(
                target.get("labels", {}).get("instance", "unknown") for target in down
            )
            raise ValueError(f"{job}: target(s) are not up: {instances}")

    driver_is_up = grouped["spark-driver"][0].get("health") == "up"
    actual_driver_state = "active" if driver_is_up else "inactive"
    if actual_driver_state != expected_driver_state:
        raise ValueError(
            f"spark-driver: expected {expected_driver_state}, observed {actual_driver_state}"
        )

    return {
        "spark-master": len(grouped["spark-master"]),
        "spark-workers": len(grouped["spark-workers"]),
        "driver_state": actual_driver_state,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--driver-state",
        choices=("active", "inactive"),
        default="active",
        help="expected state of the short-lived Spark driver endpoint",
    )
    args = parser.parse_args()

    try:
        with urlopen(PROMETHEUS_TARGETS_URL, timeout=8) as response:
            payload = json.load(response)
        if payload.get("status") != "success":
            raise ValueError("Prometheus returned a non-success target response")
        targets = payload["data"]["activeTargets"]
        summary = validate_targets(targets, expected_driver_state=args.driver_state)
    except Exception as exc:
        print(f"Spark monitoring target check failed: {exc}", file=sys.stderr)
        return 1

    for target in targets:
        job = target.get("labels", {}).get("job")
        if job in EXPECTED_TARGET_COUNTS:
            print(f"{job} {target.get('labels', {}).get('instance', 'unknown')}: {target.get('health')}")
    print(
        "Spark targets verified: "
        f"master={summary['spark-master']}, workers={summary['spark-workers']}, "
        f"driver={summary['driver_state']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
