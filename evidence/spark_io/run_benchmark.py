"""Run one real Parquet scan case against the local MinIO-backed Spark cluster."""

from __future__ import annotations

import argparse
import json
import os
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


CASES = {
    "all-columns-no-pushdown": {
        "projection": "all",
        "pushdown": False,
        "filter": None,
    },
    "nine-columns-no-pushdown": {
        "projection": "nine",
        "pushdown": False,
        "filter": None,
    },
    "nine-columns-month-pushdown": {
        "projection": "nine",
        "pushdown": True,
        "filter": "month",
    },
    "nine-columns-day-pushdown": {
        "projection": "nine",
        "pushdown": True,
        "filter": "day",
    },
}

NINE_COLUMNS = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "PULocationID",
    "payment_type",
    "fare_amount",
    "tip_amount",
    "total_amount",
]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--case", choices=sorted(CASES), required=True)
    parser.add_argument("--hold-seconds", type=int, default=0)
    args = parser.parse_args()
    spec = CASES[args.case]
    app_name = f"nyc-tlc-parquet-io-{args.case}"

    spark = (
        SparkSession.builder.appName(app_name)
        .master("spark://spark-master:7077")
        .config("spark.driver.host", "spark-client")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.driver.port", "39001")
        .config("spark.blockManager.port", "39002")
        .config("spark.ui.port", "4040")
        .config("spark.cores.max", "2")
        .config("spark.executor.instances", "2")
        .config("spark.executor.cores", "1")
        .config("spark.executor.memory", "1g")
        .config("spark.dynamicAllocation.enabled", "false")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", "file:/opt/spark-events/events")
        .config("spark.sql.parquet.filterPushdown", str(spec["pushdown"]).lower())
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.files.maxPartitionBytes", str(16 * 1024 * 1024))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    source_uri = "s3a://nyc-taxi/yellow_tripdata_2019-01.parquet"
    source = spark.read.parquet(source_uri)
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    source_path = spark.sparkContext._jvm.org.apache.hadoop.fs.Path(source_uri)
    source_size = source_path.getFileSystem(hadoop_conf).getFileStatus(source_path).getLen()
    source_columns = source.columns
    missing = sorted(set(NINE_COLUMNS) - set(source_columns))
    if missing:
        raise RuntimeError(f"The actual 2019-01 source is missing expected fields: {missing}")

    selected_columns = source_columns if spec["projection"] == "all" else NINE_COLUMNS
    frame = source.select(*selected_columns)
    if spec["filter"] == "month":
        frame = frame.where(
            (F.col("tpep_pickup_datetime") >= F.lit("2019-01-01 00:00:00").cast("timestamp_ntz"))
            & (F.col("tpep_pickup_datetime") < F.lit("2019-02-01 00:00:00").cast("timestamp_ntz"))
        )
    elif spec["filter"] == "day":
        frame = frame.where(
            (F.col("tpep_pickup_datetime") >= F.lit("2019-01-15 00:00:00").cast("timestamp_ntz"))
            & (F.col("tpep_pickup_datetime") < F.lit("2019-01-16 00:00:00").cast("timestamp_ntz"))
        )

    plan = frame._jdf.queryExecution().executedPlan().toString()
    explain_path = Path("evidence/spark_io") / f"plan_{args.case}.txt"
    explain_path.parent.mkdir(parents=True, exist_ok=True)
    explain_path.write_text(plan + "\n", encoding="utf-8")
    if spec["pushdown"] and spec["filter"] in {"month", "day"}:
        pushed_filter_line = next(
            (line for line in plan.splitlines() if "PushedFilters:" in line), ""
        )
        # Spark 3.5.7 truncates long PushedFilters lists with "..." in this
        # textual plan, so require the lower-bound name and the upper-bound
        # operator prefix in the same scan line.
        required_filters = ("GreaterThanOrEqual(tpep_pickup_datetime", "Less")
        if not all(token in pushed_filter_line for token in required_filters):
            raise RuntimeError(
                "Spark plan did not push both pickup timestamp bounds into Parquet: "
                f"{pushed_filter_line or 'PushedFilters not found'}"
            )

    started = datetime.now().astimezone().isoformat(timespec="seconds")
    rows_read = frame.rdd.map(lambda row: len(row)).count()
    app_id = spark.sparkContext.applicationId
    result = {
        "application_id": app_id,
        "case": args.case,
        "source_uri": source_uri,
        "source_bytes_on_disk": source_size,
        "source_columns": source_columns,
        "source_column_count": len(source_columns),
        "selected_column_count": len(selected_columns),
        "selected_columns": selected_columns,
        "filter_pushdown_enabled": bool(spec["pushdown"]),
        "filter": spec["filter"],
        "row_count": rows_read,
        "started_at_local": started,
        "event_log_dir": "evidence/spark_io/events",
        "explain_file": str(explain_path).replace("\\", "/"),
        "hold_seconds": args.hold_seconds,
    }
    result_path = Path("evidence/spark_io") / f"result_{args.case}.json"
    result_path.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False), flush=True)
    if args.hold_seconds:
        import time

        time.sleep(args.hold_seconds)
    spark.stop()


if __name__ == "__main__":
    main()
