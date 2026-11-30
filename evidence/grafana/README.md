# Grafana and Prometheus evidence

This evidence is from the Docker Spark demonstration on one host. It uses the two real TLC Parquet files staged in MinIO and does not monitor or rerun the 129-month Colab ETL.

The observed run is `app-20261130031739-0002`. Spark read 14,745,987 rows with a pickup zone and produced 263 zone aggregates. The dashboard separates the two worker processes and filters executor charts by the selected application ID.

The Prometheus counters match the event log for this application: 93 completed tasks, 307,963,648 input bytes, 153,181,980 shuffle-read bytes, and 153,031,496 shuffle-write bytes. The event log reports 76,583,442 remote-read bytes and 76,598,538 local-read bytes. These measurements describe the two-file Docker demonstration on one host.

## Files

- `grafana-spark-monitoring.png`: screenshot of the provisioned Grafana dashboard while the demo driver was active.
- `grafana-spark-monitoring-after-run.png`: dashboard screenshot after the app stopped; the driver is explicitly `INACTIVE` while the master and both workers remain `UP`.
- `targets-during-run.json`: Prometheus targets and scrape time for the active application.
- `targets-after-run.json`: target state after the application exits; the driver must read inactive while master and workers remain up.
- `spark-driver-metrics.prom`: raw exposition from Spark's `/metrics/executors/prometheus` endpoint.
- `metric-comparison-during-run.json`: direct Spark exposition values compared with Prometheus query values; equality is recorded per metric and executor.
- `check_live_targets.py`: standard-library smoke check for one master, two workers, and the expected driver state.

The master/worker `/metrics/prometheus` servlet is marked experimental by Spark 3.5.7. The driver executor endpoint is captured only while its Spark application is running. Prometheus keeps local scrape data for seven days; a stopped driver is not reported as live.

## Run the demonstration

From the repository root, with the local `.env` configured:

```powershell
docker compose --env-file .env -f docker/spark-cluster/compose.yaml --profile monitoring up -d minio spark-master spark-worker-1 spark-worker-2 spark-client prometheus grafana
docker compose --env-file .env -f docker/spark-cluster/compose.yaml exec -T spark-client /opt/spark/bin/spark-submit --packages org.apache.hadoop:hadoop-aws:3.3.4,org.wildfly.openssl:wildfly-openssl:1.0.7.Final --conf spark.jars.ivy=/tmp/spark-ivy /workspace/evidence/spark_cluster/run_shuffle_demo.py --source-uri s3a://nyc-taxi/two-months/ --hold-seconds 300
```

Open Grafana at `http://127.0.0.1:3000`. The local admin password is read from `.env`; it is not stored in this repository. Check targets from the Spark client container:

```powershell
docker exec spark-cluster-spark-client-1 python3 /workspace/evidence/grafana/check_live_targets.py --driver-state active
docker exec spark-cluster-spark-client-1 python3 /workspace/evidence/grafana/check_live_targets.py --driver-state inactive
```

The first check passes during the application hold; the second passes after it exits. Stop only the optional monitoring services with:

```powershell
docker compose --env-file .env -f docker/spark-cluster/compose.yaml --profile monitoring stop grafana prometheus
```
