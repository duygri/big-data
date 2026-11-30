# Grafana Spark Monitoring Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (- [ ]) syntax for tracking.

**Goal:** Add an optional local Grafana dashboard backed by Prometheus metrics from the real Spark Docker two-worker demo.

**Architecture:** Enable Spark 3.5.7 metrics, then add Prometheus and Grafana as an optional Compose profile. Provision the data source and dashboard from Git-managed files, bind host ports to loopback, and retain local scrape data for seven days.

**Tech Stack:** Apache Spark 3.5.7, Prometheus, Grafana, Docker Compose, Python standard library.

**Spec:** docs/superpowers/specs/grafana-spark-monitoring.md

## Global Constraints

- Monitor only the one-host Spark Docker demo; the 129-month ETL remains the prior Colab local[*] run.
- Keep monitoring under the opt-in monitoring Compose profile.
- Bind host ports to 127.0.0.1; keep scrape traffic internal to Compose.
- Use observed Spark metrics only; report missing metrics as unavailable, never as fabricated zeroes.
- Mark Spark's general PrometheusServlet sink as experimental.
- Preserve HTML and Power BI dashboards; add no external alerts, dispatch, cloud hosting, or automatic action.
- Keep the Grafana password in ignored local .env; do not print or commit it.
- Do not rerun the 129-month ETL; use the two real TLC source files already staged in MinIO.

## Review Focus

- Verify Spark 3.5.7 master/worker paths and driver endpoint from raw responses before writing panel queries. If an endpoint is absent, surface that fact instead of inventing a metric.
- Driver metrics disappear when the application UI exits. Scrape during the existing hold interval and show post-run data as historical, not live.
- Metric names and labels may vary by Spark component. Base panels on captured exposition and compare query results to the raw response.
- Ensure the profile does not alter default Compose startup or trigger the one-shot MinIO client unexpectedly.
- Verify host bindings and secret handling in rendered Compose JSON and staged files.

## File Map

- Spark: docker/spark-cluster/compose.yaml, docker/spark-cluster/conf/metrics.properties, evidence/spark_cluster/run_shuffle_demo.py.
- Monitoring: docker/spark-cluster/prometheus/prometheus.yml, dashboard/grafana/provisioning/, dashboard/grafana/dashboards/spark-monitoring.json.
- Checks and evidence: tests/test_spark_monitoring_config.py, evidence/grafana/.
- Docs/report: README, ARCHITECTURE, PROGRESS, REVIEW, TASKS, COLAB_RUN, full-pipeline spec, and report DOCX/PDF.

## Task 1: Expose Spark metrics

**Files:** create tests/test_spark_monitoring_config.py and docker/spark-cluster/conf/metrics.properties; modify Compose and run_shuffle_demo.py.

**Interfaces:** master/worker metrics use the configured Prometheus servlet path; driver executor metrics use /metrics/executors/prometheus with spark.ui.prometheus.enabled=true.

- [ ] Write standard-library checks for the servlet config, Compose mounts, and driver setting.
- [ ] Run python -m unittest tests.test_spark_monitoring_config -v; confirm the expected missing-config failures.
- [ ] Add the servlet config, mount it read-only into master/workers, and enable driver executor metrics.
- [ ] Rerun the checks. Query raw master/worker responses and record the exact working paths and metric names.

## Task 2: Add Grafana and Prometheus

**Files:** modify the config checks and Compose; create the Prometheus scrape config, Grafana data-source/dashboard provisioning, and dashboard JSON; modify .env.example.

**Interfaces:** both services use profile monitoring; Grafana defaults to 127.0.0.1:3000; Prometheus scrapes master/workers and the active driver; admin password comes from GRAFANA_ADMIN_PASSWORD.

- [ ] Add failing checks for optional profile membership, loopback ports, internal Prometheus URL, and dashboard data-source UID.
- [ ] Run the checks and confirm they fail before the services and provisioning files exist.
- [ ] Add the services and provisioning files. Pin Grafana to grafana/grafana:13.3.2 and Prometheus to prom/prometheus:v3.15.1, the stable releases found in the [official Grafana release list](https://github.com/grafana/grafana/releases) and [official Prometheus release list](https://github.com/prometheus/prometheus/releases). Set local seven-day retention and a placeholder password in .env.example; keep the actual value out of Git.
- [ ] Build panels only from Task 1 observations. Validate with docker compose --env-file .env.example -f docker/spark-cluster/compose.yaml --profile monitoring config --format json, python -m unittest tests.test_spark_monitoring_config -v, and python -m json.tool dashboard/grafana/dashboards/spark-monitoring.json.
- [ ] Compare Compose output with and without the profile; the default configuration must not start Grafana or Prometheus.

## Task 3: Run the real demo and capture evidence

**Files:** extend the config checks; create evidence/grafana/targets-after-run.json, spark-driver-metrics.prom, grafana-spark-monitoring.png, and an evidence README.

**Interfaces:** run the existing PySpark demo on s3a://nyc-taxi/two-months/ with enough hold time for multiple five-second scrapes. Evidence records the new application ID and scrape time.

- [ ] Add a smoke check for healthy master/worker targets and the active driver endpoint.
- [ ] Run the check before startup; confirm it fails because the live targets are absent.
- [ ] Start the required Docker services and the monitoring profile. Run the two-file TLC demo only; do not run full ETL.
- [ ] During the hold interval, verify Prometheus targets and compare dashboard values with raw Spark metrics and the event log. Capture the actual dashboard view. After the job exits, confirm the driver is shown as inactive rather than as a live zero.
- [ ] Rerun the smoke check; expect healthy master/workers, a healthy active driver during the run, and an explicit inactive state afterward.

## Task 4: Document and update the report

**Files:** modify README, ARCHITECTURE, PROGRESS, REVIEW, TASKS, COLAB_RUN, the full-pipeline spec, and report DOCX/PDF.

- [ ] Extend the checks for local-only access, optional profile, Colab/Docker distinction, and secret hygiene; run them and confirm missing-documentation failures.
- [ ] Add concise start/stop instructions and state that Grafana monitors only the Docker demo on one machine.
- [ ] Add the verified Grafana screenshot as Hình 5.8 and a short section in Part 5. Keep HTML/Power BI descriptions and do not claim Colab ETL was monitored live.
- [ ] Render the DOCX, inspect the changed and adjacent pages plus all-page contact sheets, and regenerate the PDF.
- [ ] Run configuration checks, Compose validation, Prometheus config validation, live target checks, git diff --check, and a staged secret scan. Confirm all seven spec criteria.

## Finalization

- [ ] Stage only Grafana, evidence, documentation, and report changes; commit and push to codex/align-seven-stage-docs-2026-11-29 as previously authorized.
- [ ] Verify the remote commit and clean worktree. Do not create a ZIP.

## Execution method

Implement sequentially in this session using superpowers:executing-plans; do not spawn subagents. Implementation starts only after the user reviews and approves this plan.
