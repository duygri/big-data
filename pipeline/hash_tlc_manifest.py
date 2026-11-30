"""Stream NYC TLC Parquet URLs and record verifiable source metadata."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Mapping
from urllib.request import Request, urlopen

from .manifest import EXPECTED_MONTHS, TLC_TRIP_BASE, read_csv_rows


EXTRA_FIELDS = ("source_last_modified_utc", "metadata_collected_at_utc")
USER_AGENT = "NYC-TLC-Big-Data-Student-Project/1.0"
CHUNK_BYTES = 1024 * 1024


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _iso_utc(http_date: str) -> str:
    if not http_date:
        return ""
    value = parsedate_to_datetime(http_date)
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _stream_one(row: Mapping[str, str], timeout: int, retries: int) -> dict[str, str]:
    month = row["month"]
    url = row.get("source_uri") or TLC_TRIP_BASE.format(month=month)
    expected_url = TLC_TRIP_BASE.format(month=month)
    if url != expected_url:
        raise ValueError(f"Unexpected source URL for {month}: {url}")

    last_error: Exception | None = None
    for attempt in range(retries + 1):
        try:
            request = Request(url, headers={"User-Agent": USER_AGENT})
            digest = hashlib.sha256()
            byte_count = 0
            with urlopen(request, timeout=timeout) as response:
                if response.status != 200:
                    raise OSError(f"HTTP {response.status} for {month}")
                content_length = int(response.headers.get("Content-Length") or 0)
                source_modified = _iso_utc(response.headers.get("Last-Modified", ""))
                while True:
                    chunk = response.read(CHUNK_BYTES)
                    if not chunk:
                        break
                    byte_count += len(chunk)
                    digest.update(chunk)
            if content_length and byte_count != content_length:
                raise OSError(
                    f"Content-Length mismatch for {month}: header={content_length}, read={byte_count}"
                )
            result = dict(row)
            result.update({
                "source_uri": url,
                "source_status": "available_hash_verified",
                "size_bytes": str(byte_count),
                "sha256": digest.hexdigest(),
                # No raw file was retained or ingested into the project storage layer.
                "ingested_at_utc": "",
                "source_last_modified_utc": source_modified,
                "metadata_collected_at_utc": _utc_now(),
                "raw_retained": "false",
                "metadata_origin": "nyc_tlc_stream_sha256",
            })
            return result
        except Exception as error:
            last_error = error
            if attempt < retries:
                time.sleep(min(2 ** attempt, 8))
    assert last_error is not None
    raise RuntimeError(f"Could not stream {month} after {retries + 1} attempts: {last_error}")


def _atomic_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary_name = tempfile.mkstemp(prefix=path.name, suffix=".part", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as output:
            json.dump(payload, output, ensure_ascii=False, indent=2)
            output.write("\n")
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary_name, path)
    except Exception:
        Path(temporary_name).unlink(missing_ok=True)
        raise


def _load_checkpoint(path: Path) -> dict[str, dict[str, str]]:
    if not path.is_file():
        return {}
    payload = json.loads(path.read_text(encoding="utf-8"))
    completed = payload.get("completed", {})
    return completed if isinstance(completed, dict) else {}


def _write_manifest(path: Path, rows: list[dict[str, str]]) -> None:
    fieldnames = list(rows[0])
    for field in EXTRA_FIELDS:
        if field not in fieldnames:
            fieldnames.append(field)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary_name = tempfile.mkstemp(prefix=path.name, suffix=".part", dir=path.parent)
    try:
        with os.fdopen(fd, "w", newline="", encoding="utf-8-sig") as output:
            writer = csv.DictWriter(output, fieldnames=fieldnames, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(rows)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary_name, path)
    except Exception:
        Path(temporary_name).unlink(missing_ok=True)
        raise


def build_manifest(
    input_path: Path,
    output_path: Path,
    checkpoint_path: Path,
    workers: int = 4,
    timeout: int = 120,
    retries: int = 3,
) -> list[dict[str, str]]:
    columns, source_rows = read_csv_rows(input_path)
    required = {"month", "source_uri", "physical_rows"}
    missing = required.difference(columns)
    if missing:
        raise ValueError(f"Manifest is missing columns: {', '.join(sorted(missing))}")
    months = [row["month"] for row in source_rows]
    if months != EXPECTED_MONTHS:
        raise ValueError(f"Expected {len(EXPECTED_MONTHS)} ordered months; received {len(months)}.")

    completed = _load_checkpoint(checkpoint_path)
    for month, record in list(completed.items()):
        source = next((row for row in source_rows if row["month"] == month), None)
        if (
            source is None
            or record.get("source_uri") != source.get("source_uri")
            or not record.get("sha256")
            or not record.get("size_bytes")
            or not record.get("metadata_collected_at_utc")
        ):
            completed.pop(month, None)

    todo = [row for row in source_rows if row["month"] not in completed]
    failures: dict[str, str] = {}
    byte_count = sum(int(record.get("size_bytes", "0")) for record in completed.values())
    start = time.monotonic()
    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        futures = {
            pool.submit(_stream_one, row, timeout, retries): row["month"]
            for row in todo
        }
        finished = len(completed)
        for future in as_completed(futures):
            month = futures[future]
            try:
                record = future.result()
                completed[month] = record
                byte_count += int(record["size_bytes"])
            except Exception as error:
                failures[month] = str(error)
            finished += 1
            _atomic_json(checkpoint_path, {
                "updated_at_utc": _utc_now(),
                "completed_count": len(completed),
                "total_count": len(source_rows),
                "completed": completed,
                "failures": failures,
            })
            elapsed = max(time.monotonic() - start, 0.001)
            print(
                f"{finished}/{len(source_rows)} complete; "
                f"{byte_count / (1024**3):.2f} GiB verified; "
                f"{elapsed / 60:.1f} min; failures={len(failures)}",
                flush=True,
            )

    if failures or len(completed) != len(source_rows):
        raise RuntimeError(
            f"Manifest incomplete: {len(completed)}/{len(source_rows)} verified. "
            f"Progress saved to {checkpoint_path}; failures={failures}"
        )

    result = [completed[month] for month in EXPECTED_MONTHS]
    _write_manifest(output_path, result)
    checkpoint_path.unlink(missing_ok=True)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("artifacts/ingestion_manifest.csv"))
    parser.add_argument("--output", type=Path, default=Path("artifacts/ingestion_manifest.csv"))
    parser.add_argument("--checkpoint", type=Path, default=Path("tmp/ingestion_manifest_progress.json"))
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--timeout", type=int, default=120)
    parser.add_argument("--retries", type=int, default=3)
    args = parser.parse_args()
    rows = build_manifest(args.input, args.output, args.checkpoint, args.workers, args.timeout, args.retries)
    total_bytes = sum(int(row["size_bytes"]) for row in rows)
    print(f"Wrote {len(rows)} verified rows, {total_bytes:,} bytes, to {args.output}")


if __name__ == "__main__":
    main()
