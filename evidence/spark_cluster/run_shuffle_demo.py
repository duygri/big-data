"""Run a two-worker S3A scan and aggregation that produces a real Spark shuffle."""

from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.storagelevel import StorageLevel


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--source-uri",
        default="s3a://nyc-taxi/yellow_tripdata_2019-01.parquet",
    )
    parser.add_argument("--hold-seconds", type=int, default=120)
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("nyc-tlc-two-worker-shuffle-demo")
        .master("spark://spark-master:7077")
        .config("spark.driver.host", "spark-client")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.driver.port", "39001")
        .config("spark.blockManager.port", "39002")
        .config("spark.ui.port", "4040")
        .config("spark.ui.prometheus.enabled", "true")
        .config("spark.cores.max", "2")
        .config("spark.executor.instances", "2")
        .config("spark.executor.cores", "1")
        .config("spark.executor.memory", "1g")
        .config("spark.dynamicAllocation.enabled", "false")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", "file:/workspace/evidence/spark_cluster/eventlogs")
        .config("spark.sql.parquet.filterPushdown", "true")
        .config("spark.sql.files.maxPartitionBytes", str(16 * 1024 * 1024))
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    source_uri = args.source_uri
    rides = (
        spark.read.parquet(source_uri)
        .select("PULocationID", "total_amount", "trip_distance")
        .where(F.col("PULocationID").isNotNull())
    )
    rides.persist(StorageLevel.MEMORY_AND_DISK)
    source_rows = rides.count()

    result = (
        rides.repartition(16)
        .groupBy("PULocationID")
        .agg(
            F.count("*").alias("n_trips"),
            F.sum("total_amount").alias("sum_total_amount_usd"),
            F.avg("trip_distance").alias("mean_trip_distance_mile"),
        )
        .orderBy(F.desc("n_trips"))
    )
    plan_path = Path("evidence/spark_cluster/two_worker_shuffle_plan.txt")
    plan_path.parent.mkdir(parents=True, exist_ok=True)
    plan_path.write_text(result._jdf.queryExecution().executedPlan().toString(), encoding="utf-8")
    result.persist(StorageLevel.MEMORY_AND_DISK)
    zone_count = result.count()
    top_rows = [row.asDict(recursive=True) for row in result.limit(10).collect()]
    result.unpersist()
    rides.unpersist()
    result_path = Path("evidence/spark_cluster/two_worker_shuffle_result.json")
    result_path.write_text(
        json.dumps(
            {
                "application_id": spark.sparkContext.applicationId,
                "source_uri": source_uri,
                "source_rows_with_pickup_zone": source_rows,
                "aggregated_zone_count": zone_count,
                "top_10_by_trip_count": top_rows,
                "shuffle_partitions": 16,
                "file_max_partition_bytes": 16 * 1024 * 1024,
                "hold_seconds": args.hold_seconds,
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    print(result_path.read_text(encoding="utf-8"), flush=True)
    time.sleep(args.hold_seconds)
    spark.stop()


if __name__ == "__main__":
    main()
