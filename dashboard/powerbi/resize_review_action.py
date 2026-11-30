"""Widen the Power BI review_action column in the PBIR visual definition."""

from __future__ import annotations

import json
import os
import tempfile
import zipfile
from pathlib import Path


PBIX = Path(__file__).with_name("NYC_Taxi_Dashboard.pbix")
VISUAL_PATH = (
    "Report/definition/pages/14c895a9f06c14b70fe4/visuals/"
    "812c4a70af423e133137/visual.json"
)
VISUAL_WIDTH = 1780
COLUMN_WIDTHS = {
    "Sum(Review_Queue.actual_total_revenue_usd)": 150,
    "Review_Queue.alert": 80,
    "Review_Queue.month.Variation.Date Hierarchy.Year": 85,
    "Review_Queue.month.Variation.Date Hierarchy.Month": 95,
    "Sum(Review_Queue.forecast_total_revenue_usd)": 165,
    "Review_Queue.review_action": 650,
    "Review_Queue.status": 135,
    "Sum(Review_Queue.threshold_pct)": 105,
}


def _literal(value: str) -> dict[str, object]:
    return {"expr": {"Literal": {"Value": value}}}


def update_pbix(path: Path = PBIX) -> None:
    path = Path(path)
    temporary_fd, temporary_name = tempfile.mkstemp(
        prefix=path.stem + ".", suffix=".pbix", dir=path.parent
    )
    os.close(temporary_fd)
    try:
        with zipfile.ZipFile(path, "r") as source:
            if VISUAL_PATH not in source.namelist():
                raise FileNotFoundError(f"Expected P95 review table not found: {VISUAL_PATH}")
            visual = json.loads(source.read(VISUAL_PATH))
            projections = visual["visual"]["query"]["queryState"]["Values"]["projections"]
            query_refs = {projection["queryRef"] for projection in projections}
            if set(COLUMN_WIDTHS) != query_refs:
                raise ValueError(
                    "P95 visual columns changed; refusing to apply widths to a different layout. "
                    f"Expected {sorted(COLUMN_WIDTHS)}, found {sorted(query_refs)}."
                )

            visual["position"]["width"] = VISUAL_WIDTH
            visual_objects = visual["visual"].setdefault("objects", {})
            visual_objects["columnHeaders"] = [{
                "properties": {
                    "columnAdjustment": _literal("'fixedWidth'"),
                    "autoSizeColumnWidth": _literal("false"),
                    "defaultColumnWidth": _literal("100D"),
                }
            }]
            visual_objects["columnWidth"] = [
                {
                    "properties": {"value": _literal(f"{width}D")},
                    "selector": {"metadata": query_ref},
                }
                for query_ref, width in COLUMN_WIDTHS.items()
            ]
            encoded = (json.dumps(visual, ensure_ascii=False, indent=2) + "\n").encode("utf-8")

            with zipfile.ZipFile(temporary_name, "w") as target:
                for member in source.infolist():
                    target.writestr(
                        member,
                        encoded if member.filename == VISUAL_PATH else source.read(member.filename),
                    )

        with zipfile.ZipFile(temporary_name, "r") as check:
            bad_member = check.testzip()
            if bad_member:
                raise zipfile.BadZipFile(f"Corrupt PBIX member after update: {bad_member}")
            updated = json.loads(check.read(VISUAL_PATH))
            widths = {
                item["selector"]["metadata"]: item["properties"]["value"]["expr"]["Literal"]["Value"]
                for item in updated["visual"]["objects"]["columnWidth"]
            }
            if widths.get("Review_Queue.review_action") != "650D":
                raise ValueError("review_action width was not persisted as 650 pixels.")
            if updated["position"]["width"] != VISUAL_WIDTH:
                raise ValueError("P95 review table container width did not persist.")
        os.replace(temporary_name, path)
    except Exception:
        Path(temporary_name).unlink(missing_ok=True)
        raise


if __name__ == "__main__":
    update_pbix()
    print(f"Updated {PBIX}; review_action=650 px; visual width={VISUAL_WIDTH} px.")
