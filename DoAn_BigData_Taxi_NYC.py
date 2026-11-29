# %% [markdown]
# # Đồ án Big Data: NYC Yellow Taxi 2016–2026
#
# Notebook Colab triển khai pipeline theo các tài liệu kiến trúc và kế hoạch.
# Chạy theo thứ tự từ trên xuống. ETL toàn kỳ chỉ chạy sau khi preflight đạt.
#
# Nguồn chính thức:
# - TLC trip records: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
# - Taxi zone lookup: https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv

# %% [markdown]
# ## 0. Môi trường và phạm vi
#
# Dùng Google Colab với Google Drive, Spark driver 4 GB, local SSD tạm và
# checkpoint JSON theo tháng. Raw Parquet không được lưu trên Drive.
# Phạm vi cố định: 129 tháng từ 2016-01 đến 2026-09.

# %%
%pip install -q "pyspark>=3.5,<5" duckdb pyarrow statsmodels prophet pyngrok python-docx

# %%
from __future__ import annotations

import calendar
import gc
import csv
import hashlib
import json
import math
import os
import time
import urllib.request
import warnings
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

START_MONTH = "2016-01"
END_MONTH = "2026-09"
TLC_TRIP_BASE = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
TLC_ZONE_LOOKUP_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
DRIVE_ROOT = Path("/content/drive/MyDrive/checkpoints_taxi")
RAW_ROOT = Path("/content/data_raw")
CHECKPOINT_PREFIX = "checkpoint_"
EXPECTED_MONTHS = pd.date_range(START_MONTH, END_MONTH, freq="MS")

CANONICAL_DTYPES = {
    "tpep_pickup_datetime": "timestamp",
    "tpep_dropoff_datetime": "timestamp",
    "passenger_count": "int",
    "trip_distance": "double",
    "pulocationid": "int",
    "payment_type": "int",
    "fare_amount": "double",
    "tip_amount": "double",
    "total_amount": "double",
}

print(f"Months in scope: {len(EXPECTED_MONTHS)} ({START_MONTH} to {END_MONTH})")

# %% [markdown]
# ## 1. Colab, Drive, Spark and optional Spark UI tunnel
#
# NGROK_AUTH_TOKEN must be saved in Colab Secrets. The token is never printed.

# %%
from google.colab import drive, userdata

drive.mount("/content/drive")
RAW_ROOT.mkdir(parents=True, exist_ok=True)
DRIVE_ROOT.mkdir(parents=True, exist_ok=True)

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("NYC Yellow Taxi Single-Pass ETL")
    .master("local[*]")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.default.parallelism", "4")
    .getOrCreate()
)
spark.conf.set("spark.sql.session.timeZone", "UTC")
print("Spark version:", spark.version)
print("Spark session time zone:", spark.conf.get("spark.sql.session.timeZone"))

spark_ui_tunnel = None
try:
    ngrok_token = userdata.get("NGROK_AUTH_TOKEN")
except Exception:
    ngrok_token = None
if ngrok_token:
    from pyngrok import ngrok
    ngrok.set_auth_token(ngrok_token)
    spark_ui_tunnel = ngrok.connect(addr=4040, proto="http")
    print("Spark UI tunnel:", spark_ui_tunnel.public_url)
else:
    print("NGROK_AUTH_TOKEN is not configured; skipping public Spark UI tunnel.")

# %% [markdown]
# ## 2. Download, schema normalization and filters
#
# Files are streamed to a temporary path and renamed only after completion.
# Existing local files are reused after interrupted sessions.

# %%
import pyarrow.parquet as pq
from pyspark.sql import functions as F
from pyspark.sql import types as T


def month_key(value):
    return pd.Timestamp(value).strftime("%Y-%m")


def month_bounds(value):
    start = pd.Timestamp(value).to_period("M").start_time
    end = (start + pd.offsets.MonthBegin(1)).to_pydatetime()
    return start.strftime("%Y-%m-%d 00:00:00"), end.strftime("%Y-%m-%d 00:00:00")


def month_file_path(value):
    return RAW_ROOT / f"yellow_tripdata_{month_key(value)}.parquet"


def checkpoint_path(value):
    return DRIVE_ROOT / f"{CHECKPOINT_PREFIX}{pd.Timestamp(value):%Y_%m}.json"


def download_file(url, destination):
    """Stream a public TLC file and return elapsed seconds, bytes, and SHA-256."""
    destination = Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_suffix(destination.suffix + ".part")
    started = time.perf_counter()
    request = urllib.request.Request(url, headers={"User-Agent": "NYC-Taxi-Student-Project/1.0"})
    digest = hashlib.sha256()
    byte_count = 0
    try:
        with urllib.request.urlopen(request, timeout=120) as response, temporary.open("wb") as output:
            while True:
                chunk = response.read(1024 * 1024)
                if not chunk:
                    break
                output.write(chunk)
                digest.update(chunk)
                byte_count += len(chunk)
        if byte_count == 0:
            raise IOError(f"Downloaded file is empty: {url}")
        temporary.replace(destination)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise
    return time.perf_counter() - started, byte_count, digest.hexdigest()


def sha256_file(path, chunk_size=1024 * 1024):
    """Hash an already staged file without loading the full file into memory."""
    digest = hashlib.sha256()
    with Path(path).open("rb") as source:
        for chunk in iter(lambda: source.read(chunk_size), b""):
            digest.update(chunk)
    return digest.hexdigest()


def ensure_month_file(value):
    path = month_file_path(value)
    if path.exists() and path.stat().st_size:
        return path, 0.0, path.stat().st_size, "reused", sha256_file(path)
    elapsed, size, sha256 = download_file(TLC_TRIP_BASE.format(month=month_key(value)), path)
    return path, elapsed, size, "downloaded", sha256


def ensure_zone_lookup():
    path = RAW_ROOT / "taxi_zone_lookup.csv"
    if not path.exists():
        download_file(TLC_ZONE_LOOKUP_URL, path)
    lookup = pd.read_csv(path)
    if "LocationID" not in lookup.columns or not {"Borough", "Zone"}.issubset(lookup.columns):
        raise ValueError("Unexpected columns in the official TLC zone lookup file.")
    return path, lookup


def parquet_footer_rows(path):
    """Read physical row count from Parquet metadata without scanning trip rows."""
    return int(pq.ParquetFile(str(path)).metadata.num_rows)


def normalize_and_filter_month(path, value):
    """Return the nine-column monthly Spark frame using a half-open time range."""
    raw = spark.read.parquet(str(path))
    source_by_lower = {name.lower(): name for name in raw.columns}
    required = set(CANONICAL_DTYPES) - {"pulocationid"}
    missing = sorted(required - source_by_lower.keys())
    if missing:
        raise ValueError(f"{month_key(value)} is missing required columns: {missing}")

    select_exprs = []
    for column, dtype in CANONICAL_DTYPES.items():
        if column == "pulocationid" and column not in source_by_lower:
            select_exprs.append(F.lit(None).cast(T.IntegerType()).alias(column))
            continue
        spark_type = {
            "timestamp": T.TimestampType(),
            "int": T.IntegerType(),
            "double": T.DoubleType(),
        }[dtype]
        select_exprs.append(F.col(source_by_lower[column]).cast(spark_type).alias(column))

    canonical = raw.select(*select_exprs)
    lower, upper = month_bounds(value)
    return canonical.where(
        (F.col("tpep_pickup_datetime") >= F.lit(lower).cast(T.TimestampType()))
        & (F.col("tpep_pickup_datetime") < F.lit(upper).cast(T.TimestampType()))
    )


# %% [markdown]
# ## 2.1 Verify monthly timestamp-filter pushdown
#
# Compare the current cast-then-filter plan with a candidate that filters the
# original Parquet timestamp before casting. This is diagnostic only; it does
# not change the ETL path used by normalize_and_filter_month.

# %%
def explain_month_filter_pushdown(value="2019-01", output_path=None):
    from contextlib import redirect_stdout
    from io import StringIO

    path, _, _, _, _ = ensure_month_file(value)
    raw = spark.read.parquet(str(path))
    source_by_lower = {name.lower(): name for name in raw.columns}
    source_pickup = source_by_lower["tpep_pickup_datetime"]
    lower, upper = month_bounds(value)
    lower_bound = F.lit(lower).cast(T.TimestampType())
    upper_bound = F.lit(upper).cast(T.TimestampType())

    current_df = normalize_and_filter_month(path, value)
    source_filtered = raw.where(
        (F.col(source_pickup) >= lower_bound)
        & (F.col(source_pickup) < upper_bound)
    )
    select_exprs = []
    for column, dtype in CANONICAL_DTYPES.items():
        if column == "pulocationid" and column not in source_by_lower:
            select_exprs.append(F.lit(None).cast(T.IntegerType()).alias(column))
            continue
        spark_type = {
            "timestamp": T.TimestampType(),
            "int": T.IntegerType(),
            "double": T.DoubleType(),
        }[dtype]
        select_exprs.append(
            F.col(source_by_lower[column]).cast(spark_type).alias(column)
        )
    precast_df = source_filtered.select(*select_exprs)

    def formatted_plan(frame):
        capture = StringIO()
        with redirect_stdout(capture):
            frame.explain(mode="formatted")
        return capture.getvalue()

    current_plan = formatted_plan(current_df)
    precast_plan = formatted_plan(precast_df)

    def pushed_filters(plan):
        return [line.strip() for line in plan.splitlines() if "PushedFilters:" in line]

    report = "\n".join([
        f"Spark version: {spark.version}",
        f"Source pickup type: {raw.schema[source_pickup].dataType}",
        f"File: {path}",
        f"Current cast-then-filter PushedFilters: {pushed_filters(current_plan)}",
        f"Original-column pre-cast PushedFilters: {pushed_filters(precast_plan)}",
        "\n=== CURRENT: cast then filter ===\n" + current_plan,
        "\n=== CANDIDATE: filter source column before cast ===\n" + precast_plan,
    ])
    destination = Path(output_path or (
        f"/content/spark_month_filter_explain_{month_key(value).replace('-', '_')}.txt"
    ))
    destination.write_text(report, encoding="utf-8")
    print(f"Current PushedFilters: {pushed_filters(current_plan)}")
    print(f"Pre-cast PushedFilters: {pushed_filters(precast_plan)}")
    print(f"Saved plan: {destination}")
    return destination


pushdown_plan_path = explain_month_filter_pushdown("2019-01")


def tier_a_filter(monthly):
    """Forecast population; retains null and zero passenger counts."""
    return monthly.where(
        (F.col("fare_amount") > 0)
        & (F.col("total_amount") > 0)
        & (F.col("total_amount") < 1000)
        & (F.col("trip_distance") >= 0)
    )


def tier_b_filter(tier_a):
    """Behavior population; guards duration before speed division."""
    enriched = (
        tier_a
        .withColumn(
            "trip_duration_min",
            (F.col("tpep_dropoff_datetime").cast("long")
             - F.col("tpep_pickup_datetime").cast("long")) / 60.0,
        )
        .withColumn(
            "speed_mph",
            F.when(
                F.col("trip_duration_min") > 0,
                F.col("trip_distance") / (F.col("trip_duration_min") / 60.0),
            ),
        )
    )
    return enriched.where(
        (F.col("passenger_count") > 0)
        & (F.col("trip_duration_min") >= 1)
        & (F.col("trip_duration_min") <= 180)
        & (F.col("trip_duration_min") > 0)
        & (F.col("speed_mph") < 65)
    )

# %% [markdown]
# ## 3. Monthly Spark checkpoint
#
# The filtered month is cached once and reused for audit, Tier A and Tier B.
# A checkpoint is atomically replaced only after all aggregations finish.

# %%
def _scalar(value, default=0):
    if value is None:
        return default
    if isinstance(value, (np.integer,)):
        return int(value)
    if isinstance(value, (np.floating,)):
        value = float(value)
    if isinstance(value, float) and not math.isfinite(value):
        return default
    return value


def summarize_month_spark(path, value):
    path = Path(path)
    file_rows_total = parquet_footer_rows(path)
    monthly = normalize_and_filter_month(path, value).cache()
    try:
        raw_records = int(monthly.count())
        tier_a = tier_a_filter(monthly)
        tier_a_row = tier_a.agg(
            F.count(F.lit(1)).alias("n_trips"),
            F.sum("trip_distance").alias("sum_distance"),
            F.sum("fare_amount").alias("sum_fare"),
            F.sum("total_amount").alias("sum_total"),
        ).first().asDict()
        n_trips = int(tier_a_row["n_trips"] or 0)
        tier_b = tier_b_filter(tier_a)

        hourly_rows = (
            tier_b
            .select(
                F.hour("tpep_pickup_datetime").alias("hour"),
                F.when(F.dayofweek("tpep_pickup_datetime").isin(1, 7), 1)
                 .otherwise(0).alias("is_weekend"),
            )
            .groupBy("hour", "is_weekend")
            .count().orderBy("hour", "is_weekend").collect()
        )
        zone_rows = (
            tier_b.where(F.col("pulocationid").isNotNull())
            .groupBy("pulocationid").count().orderBy("pulocationid").collect()
        )
        card_row = (
            tier_b.where(F.col("payment_type") == 1)
            .agg(
                F.count(F.lit(1)).alias("n_card"),
                F.sum("tip_amount").alias("sum_tip_card"),
                F.sum("fare_amount").alias("sum_fare_card"),
            )
            .first().asDict()
        )

        rejected = file_rows_total - raw_records
        rejected_tier_a = raw_records - n_trips
        return {
            "year": int(pd.Timestamp(value).year),
            "month": int(pd.Timestamp(value).month),
            "audit": {
                "file_rows_total": file_rows_total,
                "raw_records": raw_records,
                "out_of_month_records": rejected,
                "out_of_month_rate_pct": rejected / file_rows_total * 100 if file_rows_total else 0.0,
                "rejected_tier_a_records": rejected_tier_a,
                "rejection_rate_tier_a_pct": (
                    rejected_tier_a / raw_records * 100 if raw_records else 0.0
                ),
            },
            "tier_a_forecast": {
                "n_trips": n_trips,
                "sum_distance": float(_scalar(tier_a_row["sum_distance"], 0.0)),
                "sum_fare": float(_scalar(tier_a_row["sum_fare"], 0.0)),
                "sum_total": float(_scalar(tier_a_row["sum_total"], 0.0)),
            },
            "tier_b_behavioral": {
                "n_valid_trips": int(sum(int(row["count"]) for row in hourly_rows)),
                "hourly_weekend_dist": [
                    {"hour": int(row["hour"]), "is_weekend": int(row["is_weekend"]),
                     "count": int(row["count"])}
                    for row in hourly_rows
                ],
                "zone_counts": {
                    str(int(row["pulocationid"])): int(row["count"]) for row in zone_rows
                },
                "card_tips": {
                    "n_card": int(card_row["n_card"] or 0),
                    "sum_tip_card": float(_scalar(card_row["sum_tip_card"], 0.0)),
                    "sum_fare_card": float(_scalar(card_row["sum_fare_card"], 0.0)),
                },
            },
        }
    finally:
        monthly.unpersist(blocking=True)
        del monthly
        gc.collect()


def ingestion_metadata(value, path, source_status, size_bytes, sha256, raw_retained=False):
    """Capture provenance measured during this month’s current Colab run."""
    return {
        "source_uri": TLC_TRIP_BASE.format(month=month_key(value)),
        "month": month_key(value),
        "source_status": source_status,
        "size_bytes": int(size_bytes),
        "physical_rows": parquet_footer_rows(path),
        "sha256": sha256,
        "ingested_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        "raw_retained": bool(raw_retained),
    }


def write_checkpoint(value, checkpoint, ingestion=None):
    destination = checkpoint_path(value)
    temporary = destination.with_suffix(".json.part")
    if ingestion is not None:
        checkpoint["ingestion"] = ingestion
    with temporary.open("w", encoding="utf-8") as output:
        json.dump(checkpoint, output, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    temporary.replace(destination)
    return destination


def process_month(value, force=False, delete_raw=True):
    destination = checkpoint_path(value)
    path = month_file_path(value)
    if destination.exists() and not force:
        if delete_raw:
            path.unlink(missing_ok=True)
        with destination.open(encoding="utf-8") as source:
            return json.load(source), {"skipped": True, "download_seconds": 0.0}

    path, download_seconds, size_bytes, source_status, sha256 = ensure_month_file(value)
    started = time.perf_counter()
    checkpoint = summarize_month_spark(path, value)
    provenance = ingestion_metadata(
        value, path, source_status, size_bytes, sha256,
        raw_retained=not delete_raw,
    )
    write_checkpoint(value, checkpoint, provenance)
    process_seconds = time.perf_counter() - started
    if delete_raw:
        path.unlink(missing_ok=True)
    return checkpoint, {
        "skipped": False,
        "download_seconds": download_seconds,
        "process_seconds": process_seconds,
        "file_bytes": size_bytes,
        "file_source": source_status,
        "sha256": sha256,
    }

# %% [markdown]
# ## 4. Independent DuckDB validation
#
# Counts and hour/weekend buckets must match exactly. Money and distance sums
# allow relative floating-point error no greater than 1e-9.

# %%
import duckdb


def _duck_quote(identifier):
    return '"' + identifier.replace('"', '""') + '"'


def summarize_month_duckdb(path, value):
    path = Path(path)
    month = month_key(value)
    lower, upper = month_bounds(value)
    parquet_literal = str(path).replace("'", "''")
    con = duckdb.connect(database=":memory:")
    try:
        schema_rows = con.execute(
            f"DESCRIBE SELECT * FROM read_parquet('{parquet_literal}')"
        ).fetchall()
        source_by_lower = {row[0].lower(): row[0] for row in schema_rows}
        expressions = []
        for column, dtype in CANONICAL_DTYPES.items():
            duck_type = {"timestamp": "TIMESTAMP", "int": "INTEGER", "double": "DOUBLE"}[dtype]
            source = source_by_lower.get(column)
            if source is None:
                if column == "pulocationid":
                    expressions.append(f"CAST(NULL AS {duck_type}) AS {column}")
                    continue
                raise ValueError(f"{month} is missing required column {column}")
            expressions.append(
                f"TRY_CAST({_duck_quote(source)} AS {duck_type}) AS {column}"
            )

        con.execute(
            f"CREATE TEMP TABLE monthly AS SELECT {', '.join(expressions)} "
            f"FROM read_parquet('{parquet_literal}') "
            f"WHERE tpep_pickup_datetime >= TIMESTAMP '{lower}' "
            f"AND tpep_pickup_datetime < TIMESTAMP '{upper}'"
        )
        con.execute("""
            CREATE TEMP TABLE tier_a AS
            SELECT * FROM monthly
            WHERE fare_amount > 0 AND total_amount > 0
              AND total_amount < 1000 AND trip_distance >= 0
        """)
        con.execute("""
            CREATE TEMP TABLE tier_b AS
            SELECT * FROM (
                SELECT *,
                    CASE WHEN trip_duration_min > 0
                         THEN trip_distance / (trip_duration_min / 60.0)
                    END AS speed_mph
                FROM (
                    SELECT *,
                        date_diff('second', tpep_pickup_datetime, tpep_dropoff_datetime) / 60.0
                            AS trip_duration_min
                    FROM tier_a
                ) AS with_duration
            ) AS with_speed
            WHERE passenger_count > 0
              AND trip_duration_min >= 1
              AND trip_duration_min <= 180
              AND trip_duration_min > 0
              AND speed_mph < 65
        """)
        counts = con.execute("""
            SELECT COUNT(*) AS raw_records,
                COUNT(*) FILTER (WHERE fare_amount > 0 AND total_amount > 0
                                 AND total_amount < 1000 AND trip_distance >= 0) AS n_trips,
                COALESCE(SUM(trip_distance) FILTER (WHERE fare_amount > 0 AND total_amount > 0
                                 AND total_amount < 1000 AND trip_distance >= 0), 0) AS sum_distance,
                COALESCE(SUM(fare_amount) FILTER (WHERE fare_amount > 0 AND total_amount > 0
                                 AND total_amount < 1000 AND trip_distance >= 0), 0) AS sum_fare,
                COALESCE(SUM(total_amount) FILTER (WHERE fare_amount > 0 AND total_amount > 0
                                 AND total_amount < 1000 AND trip_distance >= 0), 0) AS sum_total
            FROM monthly
        """).fetchone()
        hourly = con.execute("""
            SELECT hour(tpep_pickup_datetime) AS hour,
                   CASE WHEN dayofweek(tpep_pickup_datetime) IN (0, 6) THEN 1 ELSE 0 END AS is_weekend,
                   COUNT(*) AS count
            FROM tier_b GROUP BY 1, 2 ORDER BY 1, 2
        """).fetchall()
        zones = con.execute("""
            SELECT pulocationid, COUNT(*) AS count
            FROM tier_b WHERE pulocationid IS NOT NULL
            GROUP BY 1 ORDER BY 1
        """).fetchall()
        card = con.execute("""
            SELECT COUNT(*) AS n_card,
                   COALESCE(SUM(tip_amount), 0) AS sum_tip_card,
                   COALESCE(SUM(fare_amount), 0) AS sum_fare_card
            FROM tier_b WHERE payment_type = 1
        """).fetchone()
        return {
            "file_rows_total": parquet_footer_rows(path),
            "raw_records": int(counts[0]),
            "n_trips": int(counts[1]),
            "sum_distance": float(counts[2]),
            "sum_fare": float(counts[3]),
            "sum_total": float(counts[4]),
            "hourly_weekend_dist": [
                {"hour": int(r[0]), "is_weekend": int(r[1]), "count": int(r[2])}
                for r in hourly
            ],
            "zone_counts": {str(int(r[0])): int(r[1]) for r in zones},
            "card_tips": {
                "n_card": int(card[0]),
                "sum_tip_card": float(card[1]),
                "sum_fare_card": float(card[2]),
            },
        }
    finally:
        con.close()


def checkpoint_metrics(checkpoint):
    return {
        "file_rows_total": checkpoint["audit"]["file_rows_total"],
        "raw_records": checkpoint["audit"]["raw_records"],
        "n_trips": checkpoint["tier_a_forecast"]["n_trips"],
        "sum_distance": checkpoint["tier_a_forecast"]["sum_distance"],
        "sum_fare": checkpoint["tier_a_forecast"]["sum_fare"],
        "sum_total": checkpoint["tier_a_forecast"]["sum_total"],
        "hourly_weekend_dist": checkpoint["tier_b_behavioral"]["hourly_weekend_dist"],
        "zone_counts": checkpoint["tier_b_behavioral"]["zone_counts"],
        "card_tips": checkpoint["tier_b_behavioral"]["card_tips"],
    }


def compare_spark_duckdb(value, spark_metrics, duck_metrics):
    month = month_key(value)
    for key in ("file_rows_total", "raw_records", "n_trips"):
        if int(spark_metrics[key]) != int(duck_metrics[key]):
            raise AssertionError(
                f"{month} count mismatch for {key}: Spark={spark_metrics[key]}, "
                f"DuckDB={duck_metrics[key]}"
            )
    max_relative_error = 0.0
    for key in ("sum_distance", "sum_fare", "sum_total"):
        left, right = float(spark_metrics[key]), float(duck_metrics[key])
        relative_error = abs(left - right) / max(abs(left), abs(right), 1.0)
        max_relative_error = max(max_relative_error, relative_error)
        if relative_error > 1e-9:
            raise AssertionError(f"{month} sum mismatch for {key}: {relative_error:.3g}")
    for key in ("hourly_weekend_dist", "zone_counts"):
        if spark_metrics[key] != duck_metrics[key]:
            raise AssertionError(f"{month} mismatch for {key}")
    spark_card, duck_card = spark_metrics["card_tips"], duck_metrics["card_tips"]
    if int(spark_card["n_card"]) != int(duck_card["n_card"]):
        raise AssertionError(f"{month} mismatch for card transaction count")
    for key in ("sum_tip_card", "sum_fare_card"):
        left, right = float(spark_card[key]), float(duck_card[key])
        relative_error = abs(left - right) / max(abs(left), abs(right), 1.0)
        max_relative_error = max(max_relative_error, relative_error)
        if relative_error > 1e-9:
            raise AssertionError(f"{month} card sum mismatch for {key}: {relative_error:.3g}")
    return {
        "month": month,
        "counts": "exact",
        "max_sum_relative_error": max_relative_error,
        "hourly_weekend": "exact",
        "zones_and_card_count": "exact",
    }

# %% [markdown]
# ## 5. Preflight benchmark and cross-validation
#
# Runtime benchmark: 2016-03 and 2019-01. Independent validation:
# 2016-01, 2019-01 and 2025-01. Canonical schema comparison:
# 2016-01 and 2024-01.

# %%
def run_preflight():
    validation_months = ["2016-01", "2019-01", "2025-01"]
    benchmark_months = ["2016-03", "2019-01"]
    schema_months = ["2016-01", "2024-01"]
    validation_results = []
    schema_results = []
    benchmark_rows = []

    for month in sorted(set(validation_months + benchmark_months + schema_months)):
        path, download_seconds, file_bytes, source_status, sha256 = ensure_month_file(month)
        if month in schema_months:
            schema = normalize_and_filter_month(path, month).schema
            observed = [(field.name, field.dataType.simpleString()) for field in schema.fields]
            expected = [(name, dtype) for name, dtype in CANONICAL_DTYPES.items()]
            if observed != expected:
                raise AssertionError(f"{month} canonical schema mismatch: {observed}")
            schema_results.append({"month": month, "columns_and_types": "exact"})
        started = time.perf_counter()
        checkpoint = summarize_month_spark(path, month)
        provenance = ingestion_metadata(month, path, source_status, file_bytes, sha256)
        write_checkpoint(month, checkpoint, provenance)
        process_seconds = time.perf_counter() - started
        if month in validation_months:
            duck = summarize_month_duckdb(path, month)
            validation_results.append(
                compare_spark_duckdb(month, checkpoint_metrics(checkpoint), duck)
            )
        if month in benchmark_months:
            benchmark_rows.append({
                "month": month,
                "file_rows_total": checkpoint["audit"]["file_rows_total"],
                "process_seconds": process_seconds,
                "download_seconds": download_seconds,
                "file_bytes": file_bytes,
                "source": source_status,
            })
        path.unlink(missing_ok=True)
        gc.collect()

    measured_rows = sum(row["file_rows_total"] for row in benchmark_rows)
    measured_seconds = sum(row["process_seconds"] for row in benchmark_rows)
    rows_per_second = measured_rows / measured_seconds if measured_seconds else float("nan")
    # Exact physical row total measured for the 129-month project scope.
    projected_processing_hours = 689_093_408 / rows_per_second / 3600
    mean_download_seconds = float(np.mean([r["download_seconds"] for r in benchmark_rows]))
    projected_download_hours = mean_download_seconds * len(EXPECTED_MONTHS) / 3600

    print("Spark/DuckDB cross-validation:")
    display(pd.DataFrame(validation_results))
    print("Canonical schema comparison:")
    display(pd.DataFrame(schema_results))
    print("Two-month benchmark:")
    display(pd.DataFrame(benchmark_rows))
    print(f"Observed rate: {rows_per_second:,.0f} physical rows/second")
    print(
        "Projected processing time for 689,093,408 rows: "
        f"{projected_processing_hours:.2f} hours"
    )
    print(f"Estimated downloads at measured per-file mean: {projected_download_hours:.2f} hours")
    print("Use 2–3 year-range sessions if processing estimate exceeds 2.5 hours.")
    return {
        "passed": len(validation_results) == 3 and len(schema_results) == 2,
        "validation": validation_results,
        "schema": schema_results,
        "benchmark": benchmark_rows,
        "rows_per_second": rows_per_second,
        "projected_processing_hours": projected_processing_hours,
        "projected_download_hours": projected_download_hours,
    }


PREFLIGHT = run_preflight()
if not PREFLIGHT["passed"]:
    raise RuntimeError("Preflight did not validate all representative months.")

# %% [markdown]
# ## 6. Process 129 months and assemble df_master
#
# For multi-session processing, change FIRST_MONTH and LAST_MONTH to a closed
# month range. Drive checkpoints make a re-run idempotent.
# If processing spans multiple Colab sessions, run the ETL cell once per range
# and stop there. Continue to assembly and analysis after all ranges are done.

# %%
FIRST_MONTH = START_MONTH
LAST_MONTH = END_MONTH


def run_etl_range(first_month=FIRST_MONTH, last_month=LAST_MONTH):
    assert PREFLIGHT["passed"], "Complete preflight before full ETL."
    months = pd.date_range(first_month, last_month, freq="MS")
    rows = []
    for value in months:
        checkpoint, timing = process_month(value)
        rows.append({
            "month": month_key(value),
            "n_trips": checkpoint["tier_a_forecast"]["n_trips"],
            "skipped": timing["skipped"],
            "process_seconds": timing.get("process_seconds", 0.0),
        })
        print(f"{month_key(value)}: {'checkpoint exists' if timing['skipped'] else 'processed'}")
    return pd.DataFrame(rows)


etl_run = run_etl_range()
display(etl_run.tail())

# %% [markdown]
# ### 6.1 Assemble the master table after all month ranges are complete
#
# This separate cell lets intermediate Colab sessions stop after ETL.

# %%


def load_checkpoints():
    checkpoints = {}
    for value in EXPECTED_MONTHS:
        path = checkpoint_path(value)
        if not path.exists():
            raise FileNotFoundError(f"Missing checkpoint: {path}")
        with path.open(encoding="utf-8") as source:
            checkpoints[month_key(value)] = json.load(source)
    if len(checkpoints) != 129:
        raise ValueError("Expected exactly 129 consecutive monthly checkpoints.")
    return checkpoints


def export_ingestion_manifest(checkpoint_map, destination):
    """Atomically export observed ingestion data and honest legacy metadata."""
    columns = [
        "month", "source_uri", "source_status", "size_bytes", "physical_rows",
        "sha256", "ingested_at_utc", "raw_retained",
    ]
    rows = []
    for value in EXPECTED_MONTHS:
        month = month_key(value)
        checkpoint = checkpoint_map.get(month)
        if checkpoint is None:
            continue
        audit = checkpoint.get("audit", {})
        observed = checkpoint.get("ingestion")
        if not isinstance(observed, dict):
            observed = {}
        source_uri = observed.get("source_uri") or TLC_TRIP_BASE.format(month=month)
        physical_rows = observed.get("physical_rows")
        if physical_rows in (None, ""):
            physical_rows = audit.get("file_rows_total", "")
        elif audit.get("file_rows_total") is not None and int(physical_rows) != int(audit["file_rows_total"]):
            raise ValueError(
                f"{month} physical row mismatch between ingestion metadata "
                f"({physical_rows}) and checkpoint audit ({audit['file_rows_total']})."
            )
        legacy = not observed
        rows.append({
            "month": month,
            "source_uri": source_uri,
            "source_status": "legacy_processed_metadata_only" if legacy else observed.get("source_status", ""),
            "size_bytes": "" if legacy else observed.get("size_bytes", ""),
            "physical_rows": physical_rows,
            "sha256": "" if legacy else observed.get("sha256", ""),
            "ingested_at_utc": "" if legacy else observed.get("ingested_at_utc", ""),
            "raw_retained": "false" if legacy else str(bool(observed.get("raw_retained", False))).lower(),
        })

    if not rows:
        raise ValueError("Cannot export an ingestion manifest without checkpoint rows.")
    destination = Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_name(destination.name + ".part")
    try:
        with temporary.open("w", encoding="utf-8", newline="") as output:
            writer = csv.DictWriter(output, fieldnames=columns, extrasaction="raise")
            writer.writeheader()
            writer.writerows(rows)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary, destination)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise
    return destination


def assemble_master(checkpoints):
    records = []
    for value in EXPECTED_MONTHS:
        checkpoint = checkpoints[month_key(value)]
        tier_a = checkpoint["tier_a_forecast"]
        n_trips = int(tier_a["n_trips"])
        sum_total = float(tier_a["sum_total"])
        sum_distance = float(tier_a["sum_distance"])
        records.append({
            "ds": pd.Timestamp(value),
            "file_rows_total": int(checkpoint["audit"]["file_rows_total"]),
            "n_trips": n_trips,
            "sum_total": sum_total,
            "revenue_per_trip": sum_total / n_trips if n_trips else np.nan,
            "sum_distance": sum_distance,
            "avg_distance": sum_distance / n_trips if n_trips else np.nan,
        })
    master = pd.DataFrame.from_records(records)
    master.to_parquet(DRIVE_ROOT / "df_master.parquet", index=False)
    master.to_csv(DRIVE_ROOT / "df_master.csv", index=False)
    export_ingestion_manifest(checkpoints, DRIVE_ROOT / "ingestion_manifest.csv")
    return master


checkpoints = load_checkpoints()
df_master = assemble_master(checkpoints)
print("Master rows and columns:", df_master.shape)
display(df_master.head())

# %% [markdown]
# ## 7. Data sanity checks
#
# Checks report the observed values without changing filters to force an
# expected result. Investigate out-of-range findings and record them in
# PROGRESS.md.

# %%
def build_sanity_report(master, checkpoint_map):
    frame = master.set_index("ds").sort_index()
    april_2019 = frame.loc[pd.Timestamp("2019-04-01"), "n_trips"]
    april_2020 = frame.loc[pd.Timestamp("2020-04-01"), "n_trips"]
    covid_drop_pct = (1 - april_2020 / april_2019) * 100 if april_2019 else np.nan
    sep = frame.loc[pd.Timestamp("2026-09-01"), "n_trips"]
    aug = frame.loc[pd.Timestamp("2026-08-01"), "n_trips"]
    jul = frame.loc[pd.Timestamp("2026-07-01"), "n_trips"]
    latest_vs_aug_pct = abs(sep / aug - 1) * 100 if aug else np.nan
    latest_vs_jul_pct = abs(sep / jul - 1) * 100 if jul else np.nan
    audits = pd.DataFrame([
        checkpoint_map[month_key(value)]["audit"] for value in EXPECTED_MONTHS
    ])
    weighted_rejection = (
        audits["rejected_tier_a_records"].sum() / audits["raw_records"].sum() * 100
        if audits["raw_records"].sum() else np.nan
    )
    checks = [
        ("April 2020 trip decline vs April 2019", covid_drop_pct, "> 70%",
         covid_drop_pct > 70),
        ("September 2026 vs August 2026 absolute difference", latest_vs_aug_pct,
         "<= 30%", latest_vs_aug_pct <= 30),
        ("September 2026 vs July 2026 absolute difference", latest_vs_jul_pct,
         "<= 30%", latest_vs_jul_pct <= 30),
        ("Maximum out-of-month rate", audits["out_of_month_rate_pct"].max(),
         "< 1%", audits["out_of_month_rate_pct"].max() < 1),
        ("Weighted Tier A rejection rate", weighted_rejection, "< 5%",
         weighted_rejection < 5),
        ("Maximum Tier A rejection rate", audits["rejection_rate_tier_a_pct"].max(),
         "<= 20%", audits["rejection_rate_tier_a_pct"].max() <= 20),
        ("Physical rows in raw Parquet files", int(audits["file_rows_total"].sum()),
         "Record actual", True),
        ("Tier A valid trips", int(master["n_trips"].sum()), "Record actual", True),
    ]
    return pd.DataFrame([
        {"check": name, "observed": observed, "threshold": threshold,
         "status": "PASS" if passed else "INVESTIGATE"}
        for name, observed, threshold, passed in checks
    ])


sanity_report = build_sanity_report(df_master, checkpoints)
display(sanity_report)
print("Physical raw rows:", f"{df_master['file_rows_total'].sum():,}")
print("Tier A trips:", f"{df_master['n_trips'].sum():,}")

# %% [markdown]
# ## 8. Checkpoint analytics
#
# Zone-share denominator is the number of valid pickup-zone trips from July 2016
# onward, not the overall Tier A trip count. The zone lookup is broadcast after
# monthly checkpoint counts have been combined to a small table.

# %%
from pyspark.sql.functions import broadcast
from pyspark.sql.types import LongType, StructField, StructType


def collect_analytics(checkpoint_map):
    zone_totals = Counter()
    hourly_totals = Counter()
    annual_card = {}
    for value in EXPECTED_MONTHS:
        checkpoint = checkpoint_map[month_key(value)]
        behavioral = checkpoint["tier_b_behavioral"]
        if value >= pd.Timestamp("2016-07-01"):
            zone_totals.update({
                int(zone_id): int(count)
                for zone_id, count in behavioral["zone_counts"].items()
            })
        hourly_totals.update({
            (int(row["hour"]), int(row["is_weekend"])): int(row["count"])
            for row in behavioral["hourly_weekend_dist"]
        })
        year = int(value.year)
        annual_card.setdefault(
            year, {"n_card": 0, "sum_tip_card": 0.0, "sum_fare_card": 0.0}
        )
        card = behavioral["card_tips"]
        annual_card[year]["n_card"] += int(card["n_card"])
        annual_card[year]["sum_tip_card"] += float(card["sum_tip_card"])
        annual_card[year]["sum_fare_card"] += float(card["sum_fare_card"])

    hourly = pd.DataFrame([
        {"hour": hour, "is_weekend": weekend,
         "count": hourly_totals.get((hour, weekend), 0)}
        for hour in range(24) for weekend in (0, 1)
    ])
    annual_tips = pd.DataFrame([
        {
            "year": year,
            "n_card": values["n_card"],
            "sum_tip_card": values["sum_tip_card"],
            "sum_fare_card": values["sum_fare_card"],
            "tip_rate": values["sum_tip_card"] / values["sum_fare_card"]
                        if values["sum_fare_card"] else np.nan,
        }
        for year, values in sorted(annual_card.items())
    ])
    return zone_totals, hourly, annual_tips


zone_totals, hourly_distribution, annual_tips = collect_analytics(checkpoints)
lookup_path, taxi_zone_lookup = ensure_zone_lookup()
zone_schema = StructType([
    StructField("pulocationid", T.IntegerType(), False),
    StructField("zone_count", LongType(), False),
])
zone_counts_df = spark.createDataFrame(
    [(int(zone_id), int(count)) for zone_id, count in zone_totals.items()],
    schema=zone_schema,
)
lookup_spark = (
    spark.read.option("header", True).option("inferSchema", True)
    .csv(str(lookup_path))
    .select(
        F.col("LocationID").cast("int").alias("pulocationid"),
        F.col("Borough").alias("borough"),
        F.col("Zone").alias("zone"),
    )
)
zone_denominator = sum(zone_totals.values())
top_zones = (
    zone_counts_df
    .join(broadcast(lookup_spark), on="pulocationid", how="left")
    .withColumn("zone_share_pct", F.col("zone_count") / F.lit(zone_denominator) * 100)
    .orderBy(F.desc("zone_count"))
    .limit(10)
)
top_zones.explain(mode="formatted")
display(top_zones)

# %%
import matplotlib.pyplot as plt
import seaborn as sns

sns.set_theme(style="whitegrid")
hourly_plot = hourly_distribution.copy()
hourly_plot["day_type"] = hourly_plot["is_weekend"].map({0: "Weekday", 1: "Weekend"})
plt.figure(figsize=(12, 5))
sns.lineplot(data=hourly_plot, x="hour", y="count", hue="day_type", marker="o")
plt.xticks(range(24))
plt.title("Tier B trips by pickup hour: weekday vs weekend")
plt.xlabel("Pickup hour (local wall-clock hour)")
plt.ylabel("Trips")
plt.tight_layout()
plt.show()
display(annual_tips)
print("Tip-rate note: credit-card transactions only, payment_type == 1, Tier B.")

# %%
fig, axes = plt.subplots(2, 1, figsize=(14, 8), sharex=True)
axes[0].plot(df_master["ds"], df_master["n_trips"], color="#2166ac")
axes[0].set_title("Monthly valid Yellow Taxi trips")
axes[0].set_ylabel("Tier A trips")
axes[1].plot(df_master["ds"], df_master["revenue_per_trip"], color="#b2182b")
axes[1].axvline(
    pd.Timestamp("2025-01-01"), color="black", linestyle="--",
    label="Congestion fee begins",
)
axes[1].set_title("Nominal total amount per trip")
axes[1].set_ylabel("USD per trip")
axes[1].legend()
fig.tight_layout()
plt.show()
print(
    "Revenue per trip uses total_amount. The 2025 congestion fee may create a "
    "mechanical shift; do not attribute it only to inflation or fare changes "
    "without an external CPI comparison."
)

# %% [markdown]
# ## 9. Modeling data, regimes and baseline
#
# Pre-COVID is the reference category. Only shock and post-COVID indicators are
# modeled, avoiding the dummy-variable trap.

# %%
import statsmodels.api as sm
from statsmodels.stats.outliers_influence import variance_inflation_factor
from sklearn.metrics import mean_absolute_error, mean_squared_error


def build_model_data(master):
    frame = master.copy()
    frame["ds"] = pd.to_datetime(frame["ds"])
    frame = frame.sort_values("ds").reset_index(drop=True)
    frame["total_revenue"] = frame["n_trips"] * frame["revenue_per_trip"]
    frame["regime_covid_shock"] = (
        (frame["ds"] >= "2020-03-01") & (frame["ds"] <= "2021-06-01")
    ).astype(int)
    frame["regime_post_covid_shift"] = (frame["ds"] >= "2021-07-01").astype(int)
    frame["policy_congestion_fee"] = (frame["ds"] >= "2025-01-01").astype(int)
    return frame


model_data = build_model_data(df_master)
vif_design = sm.add_constant(
    model_data[["regime_covid_shock", "regime_post_covid_shift"]].astype(float),
    has_constant="add",
)
regime_rank = int(np.linalg.matrix_rank(vif_design.to_numpy()))
regime_vif = pd.DataFrame([
    {
        "variable": column,
        "VIF": variance_inflation_factor(vif_design.to_numpy(), index),
    }
    for index, column in enumerate(vif_design.columns)
    if column != "const"
])
print("Regime design rank:", regime_rank, "/", vif_design.shape[1])
display(regime_vif)

TRAIN_END = pd.Timestamp("2023-09-01")
TEST_START = pd.Timestamp("2023-10-01")
TEST_END = pd.Timestamp("2026-09-01")
train_data = model_data.loc[model_data["ds"] <= TRAIN_END].copy()
test_data = model_data.loc[
    (model_data["ds"] >= TEST_START) & (model_data["ds"] <= TEST_END)
].copy()
if len(model_data) != 129 or len(train_data) != 93 or len(test_data) != 36:
    raise ValueError(
        f"Expected 129/93/36 monthly rows; received "
        f"{len(model_data)}/{len(train_data)}/{len(test_data)}."
    )


def seasonal_naive_forecast(train_values, horizon):
    last_year = np.asarray(train_values, dtype=float)[-12:]
    if len(last_year) != 12:
        raise ValueError("Seasonal naive requires at least 12 training observations.")
    return np.tile(last_year, int(math.ceil(horizon / 12)))[:horizon]


def metric_values(actual, prediction):
    actual = np.asarray(actual, dtype=float)
    prediction = np.asarray(prediction, dtype=float)
    valid = np.isfinite(actual) & np.isfinite(prediction)
    actual, prediction = actual[valid], prediction[valid]
    mape_mask = np.abs(actual) > 1e-12
    return {
        "RMSE": float(np.sqrt(mean_squared_error(actual, prediction))),
        "MAE": float(mean_absolute_error(actual, prediction)),
        "MAPE_pct": (
            float(np.mean(np.abs(
                (actual[mape_mask] - prediction[mape_mask]) / actual[mape_mask]
            )) * 100)
            if mape_mask.any() else np.nan
        ),
    }


def regime_matrix(frame):
    return frame[["regime_covid_shock", "regime_post_covid_shift"]].astype(float)


def policy_regime_matrix(frame):
    return frame[
        ["regime_covid_shock", "regime_post_covid_shift", "policy_congestion_fee"]
    ].astype(float)

# %% [markdown]
# ## 10. Train-only backtest
#
# SARIMAX candidates are ranked using training-set AIC only. Prophet changepoints
# are fixed at March 2020 and July 2021. Test data is used only for final
# evaluation and the predeclared MAPE selection rule.

# %%
from statsmodels.tsa.holtwinters import ExponentialSmoothing
from statsmodels.tsa.statespace.sarimax import SARIMAX

SARIMAX_CANDIDATES = [
    ((1, 1, 1), (0, 1, 1, 12)),
    ((0, 1, 1), (1, 1, 0, 12)),
    ((1, 0, 1), (1, 1, 1, 12)),
]


def fit_holt_winters_forecast(train_frame, target, horizon):
    series = pd.Series(
        train_frame[target].to_numpy(dtype=float),
        index=pd.DatetimeIndex(train_frame["ds"], freq="MS"),
    )
    fitted = ExponentialSmoothing(
        series, trend="add", damped_trend=True, seasonal="add",
        seasonal_periods=12, initialization_method="estimated",
    ).fit(optimized=True, use_brute=True)
    return np.asarray(fitted.forecast(horizon), dtype=float), {"fitted": fitted}


def select_sarimax_by_train_aic(train_frame, target):
    y = train_frame[target].to_numpy(dtype=float)
    exog = regime_matrix(train_frame).to_numpy(dtype=float)
    fitted_candidates, failures = [], []
    for order, seasonal_order in SARIMAX_CANDIDATES:
        try:
            fitted = SARIMAX(
                y, exog=exog, order=order, seasonal_order=seasonal_order, trend="n",
                enforce_stationarity=False, enforce_invertibility=False,
            ).fit(disp=False, maxiter=200)
            fitted_candidates.append((float(fitted.aic), order, seasonal_order))
        except Exception as error:
            failures.append(f"{order}/{seasonal_order}: {type(error).__name__}: {error}")
    if not fitted_candidates:
        raise RuntimeError("All SARIMAX fits failed: " + " | ".join(failures))
    fitted_candidates.sort(key=lambda item: item[0])
    _, best_order, best_seasonal_order = fitted_candidates[0]
    return best_order, best_seasonal_order, fitted_candidates, failures


def fit_sarimax_backtest(train_frame, test_frame, target):
    order, seasonal_order, candidates, failures = select_sarimax_by_train_aic(
        train_frame, target
    )
    fitted = SARIMAX(
        train_frame[target].to_numpy(dtype=float),
        exog=regime_matrix(train_frame).to_numpy(dtype=float),
        order=order, seasonal_order=seasonal_order, trend="n",
        enforce_stationarity=False, enforce_invertibility=False,
    ).fit(disp=False, maxiter=200)
    prediction = fitted.get_forecast(
        steps=len(test_frame), exog=regime_matrix(test_frame).to_numpy(dtype=float)
    ).predicted_mean
    return np.asarray(prediction, dtype=float), {
        "order": order,
        "seasonal_order": seasonal_order,
        "aic_candidates": candidates,
        "failures": failures,
    }


def fit_prophet_backtest(train_frame, test_frame, target):
    from prophet import Prophet

    fit_data = train_frame[
        ["ds", target, "regime_covid_shock", "regime_post_covid_shift"]
    ].rename(columns={target: "y"})
    model = Prophet(
        yearly_seasonality=True, weekly_seasonality=False, daily_seasonality=False,
        changepoints=["2020-03-01", "2021-07-01"], uncertainty_samples=0,
    )
    for column in ("regime_covid_shock", "regime_post_covid_shift"):
        model.add_regressor(column)
    model.fit(fit_data)
    prediction = model.predict(
        test_frame[["ds", "regime_covid_shock", "regime_post_covid_shift"]]
    )
    return prediction["yhat"].to_numpy(dtype=float), {"model": model}


def run_backtests(frame, targets=("n_trips", "revenue_per_trip")):
    train = frame.loc[frame["ds"] <= TRAIN_END].copy()
    test = frame.loc[(frame["ds"] >= TEST_START) & (frame["ds"] <= TEST_END)].copy()
    outputs = {}
    for target in targets:
        horizon = len(test)
        predictions = {
            "Seasonal Naive": (
                seasonal_naive_forecast(train[target].to_numpy(), horizon),
                {"model_type": "baseline"},
            )
        }
        for name, fit in (
            ("Holt-Winters", lambda: fit_holt_winters_forecast(train, target, horizon)),
            ("SARIMAX", lambda: fit_sarimax_backtest(train, test, target)),
            ("Prophet", lambda: fit_prophet_backtest(train, test, target)),
        ):
            try:
                predictions[name] = fit()
            except Exception as error:
                print(f"{target}: {name} failed: {type(error).__name__}: {error}")

        rows = []
        for model_name, (pred, metadata) in list(predictions.items()):
            pred = np.maximum(np.asarray(pred, dtype=float), 0.0)
            actual = test[target].to_numpy(dtype=float)
            row = {"target": target, "model": model_name, **metric_values(actual, pred)}
            for label, mask in (
                ("pre_fee", test["ds"] < "2025-01-01"),
                ("post_fee", test["ds"] >= "2025-01-01"),
            ):
                row[f"{label}_MAPE_pct"] = metric_values(
                    actual[mask], pred[mask]
                )["MAPE_pct"]
            rows.append(row)
            predictions[model_name] = (pred, metadata)
        metrics = pd.DataFrame(rows).sort_values("MAPE_pct").reset_index(drop=True)
        selected = str(metrics.iloc[0]["model"])
        outputs[target] = {
            "predictions": predictions,
            "metrics": metrics,
            "selected_model": selected,
            "selected_metadata": predictions[selected][1],
        }
    return outputs


backtest_results = run_backtests(model_data)
backtest_metrics = pd.concat(
    [result["metrics"] for result in backtest_results.values()], ignore_index=True
)
display(backtest_metrics)
selected_models = {
    target: result["selected_model"] for target, result in backtest_results.items()
}
print("Selected independently by 36-month MAPE:", selected_models)

# %%
def independent_revenue_backtest(frame, backtest):
    test = frame.loc[(frame["ds"] >= TEST_START) & (frame["ds"] <= TEST_END)].copy()
    baseline_trip = backtest["n_trips"]["predictions"]["Seasonal Naive"][0]
    baseline_rev = backtest["revenue_per_trip"]["predictions"]["Seasonal Naive"][0]
    selected_trip = backtest["n_trips"]["predictions"][
        backtest["n_trips"]["selected_model"]
    ][0]
    selected_rev = backtest["revenue_per_trip"]["predictions"][
        backtest["revenue_per_trip"]["selected_model"]
    ][0]
    rows = []
    for label, trip_pred, rev_pred in (
        ("Seasonal Naive product", baseline_trip, baseline_rev),
        ("Independently selected product", selected_trip, selected_rev),
    ):
        point = np.asarray(trip_pred) * np.asarray(rev_pred)
        rows.append({
            "comparison": label,
            **metric_values(test["total_revenue"].to_numpy(dtype=float), point),
            "n_trips_model": (
                "Seasonal Naive" if label.startswith("Seasonal")
                else backtest["n_trips"]["selected_model"]
            ),
            "revenue_per_trip_model": (
                "Seasonal Naive" if label.startswith("Seasonal")
                else backtest["revenue_per_trip"]["selected_model"]
            ),
        })
    return pd.DataFrame(rows)


total_revenue_backtest = independent_revenue_backtest(model_data, backtest_results)
display(total_revenue_backtest)
print("Total revenue is trips × revenue per trip; no independent third model is fit.")

# %% [markdown]
# ## 11. Refit selected models and forecast 2026-10–2029-09
#
# SARIMAX and Prophet accept the policy regressor directly. Holt-Winters and
# Seasonal Naive do not; for those selected families an additive policy-offset
# adapter estimates the policy term on full history, removes it before fitting
# the selected base family, then adds it to future predictions. Intervals for
# this adapter are conditional on the estimated policy coefficient.

# %%
FUTURE_DATES = pd.date_range("2026-10-01", periods=36, freq="MS")
future_frame = pd.DataFrame({
    "ds": FUTURE_DATES,
    "regime_covid_shock": 0,
    "regime_post_covid_shift": 1,
    "policy_congestion_fee": 1,
})


def estimate_policy_offset(frame, target):
    data = frame.copy()
    month_dummies = pd.get_dummies(
        data["ds"].dt.month, prefix="month", drop_first=True, dtype=float
    )
    design = pd.concat(
        [
            pd.Series(1.0, index=data.index, name="const"),
            pd.Series(np.arange(len(data), dtype=float), index=data.index, name="trend"),
            data[
                ["regime_covid_shock", "regime_post_covid_shift",
                 "policy_congestion_fee"]
            ].astype(float),
            month_dummies.set_index(data.index),
        ],
        axis=1,
    ).astype(float)
    fitted = sm.OLS(data[target].astype(float).to_numpy(), design.to_numpy()).fit()
    policy_index = list(design.columns).index("policy_congestion_fee")
    return float(fitted.params[policy_index]), float(fitted.bse[policy_index])


def bootstrap_prediction_interval(point, residuals, seed=20261113, simulations=2000):
    residuals = np.asarray(residuals, dtype=float)
    residuals = residuals[np.isfinite(residuals)]
    if len(residuals) < 12:
        residuals = np.array([0.0])
    residuals = residuals - residuals.mean()
    rng = np.random.default_rng(seed)
    errors = rng.choice(residuals, size=(simulations, len(point)), replace=True)
    paths = np.asarray(point, dtype=float)[None, :] + errors
    return np.quantile(paths, 0.025, axis=0), np.quantile(paths, 0.975, axis=0)


def fit_future_series(frame, target, model_name, metadata, future):
    y = frame[target].to_numpy(dtype=float)
    horizon = len(future)
    if model_name == "SARIMAX":
        order = metadata["order"]
        seasonal_order = metadata["seasonal_order"]
        fitted = SARIMAX(
            y,
            exog=policy_regime_matrix(frame),
            order=order,
            seasonal_order=seasonal_order,
            trend="n",
            enforce_stationarity=False,
            enforce_invertibility=False,
        ).fit(disp=False, maxiter=250)
        prediction = fitted.get_forecast(
            steps=horizon,
            exog=policy_regime_matrix(future),
        )
        point = np.asarray(prediction.predicted_mean, dtype=float)
        interval = np.asarray(prediction.conf_int(alpha=0.05), dtype=float)
        parameter_names = list(fitted.param_names)
        policy_index = parameter_names.index("policy_congestion_fee")
        return point, interval[:, 0], interval[:, 1], {
            "policy_beta": float(fitted.params[policy_index]),
            "policy_beta_se": float(fitted.bse[policy_index]),
            "interval_method": "SARIMAX 95% prediction interval",
        }

    if model_name == "Prophet":
        from prophet import Prophet

        fit_data = frame[
            ["ds", target, "regime_covid_shock", "regime_post_covid_shift",
             "policy_congestion_fee"]
        ].rename(columns={target: "y"})
        model = Prophet(
            yearly_seasonality=True,
            weekly_seasonality=False,
            daily_seasonality=False,
            changepoints=["2020-03-01", "2021-07-01"],
            interval_width=0.95,
            uncertainty_samples=2000,
        )
        for column in (
            "regime_covid_shock", "regime_post_covid_shift", "policy_congestion_fee"
        ):
            model.add_regressor(column)
        model.fit(fit_data)
        prediction = model.predict(
            future[
                ["ds", "regime_covid_shock", "regime_post_covid_shift",
                 "policy_congestion_fee"]
            ]
        )
        return (
            prediction["yhat"].to_numpy(dtype=float),
            prediction["yhat_lower"].to_numpy(dtype=float),
            prediction["yhat_upper"].to_numpy(dtype=float),
            {
                "policy_beta": None,
                "policy_beta_se": None,
                "interval_method": "Prophet 95% predictive interval",
            },
        )

    policy_beta, policy_beta_se = estimate_policy_offset(frame, target)
    adjusted = y - policy_beta * frame["policy_congestion_fee"].to_numpy(dtype=float)
    if model_name == "Holt-Winters":
        series = pd.Series(adjusted, index=pd.DatetimeIndex(frame["ds"], freq="MS"))
        fitted = ExponentialSmoothing(
            series, trend="add", damped_trend=True, seasonal="add",
            seasonal_periods=12, initialization_method="estimated",
        ).fit(optimized=True, use_brute=True)
        base_point = np.asarray(fitted.forecast(horizon), dtype=float)
        residuals = np.asarray(fitted.resid, dtype=float)
        interval_method = "residual bootstrap, conditional on policy offset"
    elif model_name == "Seasonal Naive":
        base_point = seasonal_naive_forecast(adjusted, horizon)
        residuals = adjusted[12:] - adjusted[:-12]
        interval_method = "seasonal residual bootstrap, conditional on policy offset"
    else:
        raise ValueError(f"Unsupported future model: {model_name}")

    policy_path = future["policy_congestion_fee"].to_numpy(dtype=float)
    point = base_point + policy_beta * policy_path
    lower, upper = bootstrap_prediction_interval(point, residuals)
    return point, lower, upper, {
        "policy_beta": policy_beta,
        "policy_beta_se": policy_beta_se,
        "interval_method": interval_method,
    }


def run_future_forecasts(frame, backtest):
    parts, model_metadata = {}, {}
    for target in ("n_trips", "revenue_per_trip"):
        selected = backtest[target]["selected_model"]
        metadata = backtest[target]["selected_metadata"]
        point, lower, upper, info = fit_future_series(
            frame, target, selected, metadata, future_frame
        )
        point = np.maximum(point, 0.0)
        lower = np.minimum(np.maximum(lower, 0.0), point)
        upper = np.maximum(upper, point)
        parts[target] = {
            "point": point, "lower": lower, "upper": upper, "model": selected,
        }
        model_metadata[target] = info

    forecast = pd.DataFrame({"ds": FUTURE_DATES})
    for target, values in parts.items():
        forecast[f"{target}_forecast"] = values["point"]
        forecast[f"{target}_lower_95"] = values["lower"]
        forecast[f"{target}_upper_95"] = values["upper"]
        forecast[f"{target}_model"] = values["model"]
    forecast["total_revenue_forecast"] = (
        forecast["n_trips_forecast"] * forecast["revenue_per_trip_forecast"]
    )
    return forecast, model_metadata


future_forecast, future_model_metadata = run_future_forecasts(
    model_data, backtest_results
)
display(future_forecast.head())
display(pd.DataFrame(future_model_metadata).T)
future_forecast.to_csv("/content/forecast_taxi_3years.csv", index=False)

# %% [markdown]
# ## 12. Forecast visualization
#
# Plot observed values and forecast through September 2029. Confidence intervals
# are shown only for trips and revenue per trip; total revenue is a point value.

# %%
fig, axes = plt.subplots(3, 1, figsize=(15, 13), sharex=True)
plot_series = [
    (axes[0], "n_trips", "n_trips_forecast", "Monthly trips", "#2166ac"),
    (axes[1], "revenue_per_trip", "revenue_per_trip_forecast",
     "Revenue per trip (USD)", "#b2182b"),
    (axes[2], "total_revenue", "total_revenue_forecast",
     "Derived total revenue (USD)", "#1b7837"),
]
for axis, target, forecast_column, title, color in plot_series:
    axis.plot(model_data["ds"], model_data[target], color=color, label="Observed")
    model_label = (
        selected_models[target] if target in selected_models
        else "product of independently selected models"
    )
    axis.plot(
        future_forecast["ds"], future_forecast[forecast_column],
        color=color, linestyle="--", label=f"Forecast ({model_label})",
    )
    if target in ("n_trips", "revenue_per_trip"):
        axis.fill_between(
            future_forecast["ds"],
            future_forecast[f"{target}_lower_95"],
            future_forecast[f"{target}_upper_95"],
            color=color, alpha=0.18, label="95% interval",
        )
    axis.axvline(pd.Timestamp("2020-03-01"), color="gray", linestyle=":")
    axis.axvline(pd.Timestamp("2025-01-01"), color="black", linestyle="--")
    axis.set_title(title)
    axis.legend(loc="upper left", ncols=2)
axes[-1].set_xlim(pd.Timestamp("2016-01-01"), pd.Timestamp("2029-09-01"))
fig.tight_layout()
forecast_plot_path = "/content/forecast_taxi_3years.png"
fig.savefig(forecast_plot_path, dpi=300, bbox_inches="tight")
plt.show()

# %% [markdown]
# ## 13. Seven-section Word acceptance report
#
# Text, tables and figures are assembled from actual notebook results. The report
# records the Yellow Taxi scope, market coverage limits, tip treatment, and the
# congestion-fee difference between backtest and future refit.

# %%
from docx import Document
from docx.shared import Inches


def add_dataframe_table(document, frame, max_rows=40):
    visible = frame.head(max_rows)
    table = document.add_table(rows=1, cols=len(visible.columns))
    table.style = "Light Shading Accent 1"
    for index, column in enumerate(visible.columns):
        table.rows[0].cells[index].text = str(column)
    for _, row in visible.iterrows():
        cells = table.add_row().cells
        for index, value in enumerate(row):
            cells[index].text = str(value)
    return table


def create_acceptance_report(
    master, sanity, backtests, revenue_metrics, forecast, metadata,
    top_zone_frame, tips_frame, image_path,
):
    document = Document()
    document.add_heading(
        "Taxi vàng NYC: Xử lý dữ liệu lớn và phân tích", level=0
    )
    document.add_paragraph(
        "Giai đoạn nghiên cứu: tháng 01/2016–09/2026. "
        "Chân trời dự báo: tháng 10/2026–09/2029."
    )
    sections = [
        ("1. Phạm vi nghiên cứu và dữ liệu", [
            "Nghiên cứu sử dụng dữ liệu chuyến đi taxi vàng do Ủy ban Taxi và Limousine "
            "New York (NYC TLC) công bố.",
            "Dữ liệu chỉ đại diện cho taxi vàng truyền thống, không đại diện toàn bộ "
            "nhu cầu di chuyển ở New York, đặc biệt là Uber, Lyft và nhóm xe công nghệ.",
            f"Tổng dòng vật lý: {int(master['file_rows_total'].sum()):,}. "
            f"Số chuyến hợp lệ Tầng A: {int(master['n_trips'].sum()):,}.",
        ]),
        ("2. Kiến trúc và công cụ", [
            "PySpark xử lý chuẩn hóa lược đồ, lọc khoảng thời gian, bộ lọc hai tầng "
            "và tổng hợp theo tháng. Pandas, Statsmodels và Prophet xử lý chuỗi "
            "thời gian 129 điểm sau tổng hợp.",
            "Không dùng Spark MLlib vì đầu vào mô hình là một chuỗi thời gian tháng "
            "ngắn, chỉ có 129 quan sát; Statsmodels và Prophet cung cấp trực tiếp "
            "các phương pháp mùa vụ và kinh tế lượng cần thiết.",
        ]),
        ("3. ETL và chất lượng dữ liệu", [
            "Pipeline đọc từng file tháng, chỉ giữ chín cột chuẩn, lưu tổng và số đếm "
            "có tính kết hợp, giải phóng cache và xóa file thô cục bộ sau khi checkpoint hoàn tất.",
            "Các kiểm tra dữ liệu được trình bày theo số liệu quan sát; bộ lọc không "
            "được thay đổi để ép kết quả đạt ngưỡng mong muốn.",
        ]),
        ("4. Thực thi Spark và tối ưu hiệu năng", [
            "Dùng đẩy điều kiện lọc khoảng thời gian xuống Parquet, cache dữ liệu tháng "
            "một lần và broadcast bảng tra cứu zone sau khi dữ liệu đã thu nhỏ thành "
            "các tổng hợp checkpoint.",
            "Nhóm cần chụp ảnh Spark UI trong phiên chạy thực tế; kế hoạch thực thi "
            "được xuất kèm làm phụ lục kỹ thuật.",
        ]),
        ("5. Phân tích nghiệp vụ", [
            "Phân tích tiền tip chỉ gồm giao dịch payment_type == 1 trên tập sạch Tầng B. "
            "Không so sánh với tiền mặt vì hệ thống POS thường ghi tiền tip tiền mặt bằng 0.",
            "Phí tắc nghẽn CBD từ năm 2025 có thể tạo bước nhảy cơ học trong doanh thu "
            "trên chuyến; không quy kết riêng cho lạm phát hoặc giá cước nếu thiếu CPI.",
        ]),
        ("6. Backtest và dự báo", [
            "Tập huấn luyện: tháng 01/2016–09/2023. Tập kiểm định: tháng 10/2023–09/2026. "
            "Baseline chính lặp lại 12 tháng cuối của tập huấn luyện cho toàn bộ "
            "36 tháng kiểm định.",
            "Chọn mô hình riêng cho số chuyến và doanh thu trên chuyến theo MAPE. "
            "Tổng doanh thu được suy ra bằng tích hai dự báo điểm.",
        ]),
        ("7. Giới hạn phương pháp luận và kết luận", [
            "Biến phí tắc nghẽn được thêm khi tái huấn luyện toàn kỳ từ 01/2025 và "
            "giữ bằng 1 trong tương lai. Backtest không dùng biến này vì nó không "
            "biến thiên trong tập huấn luyện.",
            "Holt-Winters và Seasonal Naive không nhận biến ngoại sinh; với hai họ "
            "này, dự báo tương lai dùng một offset cộng tính của phí tắc nghẽn được "
            "ước lượng riêng. Khoảng tin cậy của offset có điều kiện trên hệ số ước lượng.",
        ]),
    ]
    for heading, paragraphs in sections:
        document.add_heading(heading, level=1)
        for paragraph in paragraphs:
            document.add_paragraph(paragraph)

    document.add_heading("Data sanity report", level=2)
    add_dataframe_table(document, sanity)
    document.add_heading("Top 10 pickup zones", level=2)
    add_dataframe_table(document, top_zone_frame)
    document.add_heading("Annual credit-card tip rates", level=2)
    add_dataframe_table(document, tips_frame)
    document.add_heading("Backtest metrics", level=2)
    add_dataframe_table(
        document,
        pd.concat([item["metrics"] for item in backtests.values()], ignore_index=True),
    )
    document.add_heading("Derived total-revenue comparison", level=2)
    add_dataframe_table(document, revenue_metrics)
    document.add_heading("36-month forecasts and 95% intervals", level=2)
    add_dataframe_table(document, forecast, max_rows=36)
    document.add_heading("Future model policy and interval details", level=2)
    metadata_frame = pd.DataFrame(metadata).T.rename_axis("target").reset_index()
    add_dataframe_table(document, metadata_frame)
    if Path(image_path).exists():
        document.add_picture(image_path, width=Inches(6.4))
    document.add_paragraph(
        "Intervals are provided only for trips and revenue per trip. Total revenue "
        "is a point forecast. Where the policy-offset adapter is used, intervals "
        "are conditional on its estimated policy coefficient."
    )
    destination = Path("/content/NYC_Taxi_Acceptance_Report.docx")
    document.save(destination)
    return destination


top_zones_pandas = top_zones.toPandas()
acceptance_report_path = create_acceptance_report(
    df_master, sanity_report, backtest_results, total_revenue_backtest,
    future_forecast, future_model_metadata, top_zones_pandas, annual_tips,
    forecast_plot_path,
)
print("Generated report:", acceptance_report_path)

# %% [markdown]
# ## 14. Spark UI evidence and downloadable artifacts
#
# The live Spark UI is available through the tunnel URL printed at setup when
# Colab Secrets contains NGROK_AUTH_TOKEN. Capture DAG, stages, and shuffle
# screenshots while running the processing stages.

# %%
plan_path = Path("/content/spark_zone_join_execution_plan.txt")
plan_path.write_text(
    top_zones._jdf.queryExecution().executedPlan().toString(),
    encoding="utf-8",
)
ARTIFACTS = [
    forecast_plot_path,
    "/content/forecast_taxi_3years.csv",
    str(acceptance_report_path),
    str(plan_path),
    str(pushdown_plan_path),
]
print("Artifacts generated in the Colab runtime:")
for artifact in ARTIFACTS:
    print(artifact)

from google.colab import files
# Uncomment one at a time to download an artifact:
# files.download(ARTIFACTS[0])

# %% [markdown]
# ## 15. Optional W&B evaluation logging
#
# Store `WANDB_API_KEY` in Colab Secrets and enable notebook access before running
# this cell. It logs the existing backtest and forecast outputs; it does not rerun
# ETL or model fitting. These classical time-series models have no epoch history,
# so the logged history is actual/predicted/error by month for each test model.

# %%
%pip -q install wandb

from google.colab import userdata
import wandb

try:
    wandb_api_key = userdata.get("WANDB_API_KEY")
except Exception:
    wandb_api_key = None

if not wandb_api_key:
    print(
        "W&B logging skipped. Add WANDB_API_KEY in Colab Secrets, "
        "enable notebook access, then rerun this cell."
    )
else:
    wandb.login(key=wandb_api_key)

    test_frame_for_wandb = model_data.loc[
        (model_data["ds"] >= TEST_START) & (model_data["ds"] <= TEST_END)
    ].sort_values("ds").reset_index(drop=True)
    history_rows = []
    for target, result in backtest_results.items():
        actual_values = test_frame_for_wandb[target].to_numpy(dtype=float)
        for model_name, (prediction_values, _metadata) in result["predictions"].items():
            prediction_values = np.maximum(
                np.asarray(prediction_values, dtype=float), 0.0
            )
            for month_index, (month, actual, prediction) in enumerate(
                zip(test_frame_for_wandb["ds"], actual_values, prediction_values)
            ):
                residual = float(actual - prediction)
                history_rows.append({
                    "month_index": month_index,
                    "month": pd.Timestamp(month).strftime("%Y-%m"),
                    "target": target,
                    "model": model_name,
                    "selected": model_name == result["selected_model"],
                    "actual": float(actual),
                    "prediction": float(prediction),
                    "residual_actual_minus_prediction": residual,
                    "absolute_error": abs(residual),
                    "absolute_percentage_error": (
                        abs(residual / float(actual)) * 100
                        if abs(float(actual)) > 1e-12 else np.nan
                    ),
                })

    backtest_history = pd.DataFrame(history_rows)
    backtest_metrics.to_csv("/content/backtest_metrics.csv", index=False)
    backtest_history.to_csv("/content/backtest_predictions.csv", index=False)
    total_revenue_backtest.to_csv(
        "/content/total_revenue_backtest.csv", index=False
    )

    run_config = {
        "scope_start": START_MONTH,
        "scope_end": END_MONTH,
        "monthly_observations": int(len(model_data)),
        "train_start": str(model_data["ds"].min().date()),
        "train_end": str(TRAIN_END.date()),
        "test_start": str(TEST_START.date()),
        "test_end": str(TEST_END.date()),
        "test_months": int(len(test_frame_for_wandb)),
        "selection_metric": "36-month MAPE",
        "selected_models": selected_models,
    }

    with wandb.init(
        project="nyc-yellow-taxi-forecast",
        name="yellow-taxi-backtest-forecast-2026-11-13",
        job_type="evaluation",
        config=run_config,
    ) as wandb_run:
        wandb_run.summary["selected_models"] = selected_models
        for month_index in range(len(test_frame_for_wandb)):
            monthly_rows = backtest_history.loc[
                backtest_history["month_index"] == month_index
            ]
            step_metrics = {"test/month_index": month_index}
            for row in monthly_rows.itertuples(index=False):
                prefix = f"backtest/{row.target}/{row.model}"
                step_metrics[f"{prefix}/actual"] = row.actual
                step_metrics[f"{prefix}/prediction"] = row.prediction
                step_metrics[f"{prefix}/absolute_error"] = row.absolute_error
            wandb_run.log(step_metrics, step=month_index)

        wandb_run.log({
            "backtest/metrics_table": wandb.Table(dataframe=backtest_metrics),
            "backtest/monthly_predictions": wandb.Table(dataframe=backtest_history),
            "backtest/total_revenue_comparison": wandb.Table(
                dataframe=total_revenue_backtest
            ),
            "forecast/36_month_table": wandb.Table(
                dataframe=future_forecast.assign(
                    ds=future_forecast["ds"].astype(str)
                )
            ),
            "forecast/chart": wandb.Image(forecast_plot_path),
        })

        result_artifact = wandb.Artifact(
            "nyc-yellow-taxi-forecast-results", type="evaluation-results"
        )
        for result_file in (
            "/content/backtest_metrics.csv",
            "/content/backtest_predictions.csv",
            "/content/total_revenue_backtest.csv",
            "/content/forecast_taxi_3years.csv",
            forecast_plot_path,
        ):
            result_artifact.add_file(result_file)
        wandb_run.log_artifact(result_artifact)
        print("W&B run:", wandb_run.url)


# %% [markdown]
# ## Completion checklist
#
# This notebook implements the workflow; do not mark runtime tasks complete
# until their cells have run and actual outputs have been recorded in
# PROGRESS.md and TASKS.md. Record:
#
# - Spark and DuckDB agreement for 2016-01, 2019-01 and 2025-01.
# - Benchmark throughput and processing/download estimates.
# - Data sanity report and actual raw-row / valid-trip totals.
# - Spark UI screenshots, DAG and shuffle evidence.
# - Backtest scores, selected models, forecast image and generated report.

