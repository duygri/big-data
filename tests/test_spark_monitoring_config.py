"""Regression checks for the Spark Prometheus endpoint configuration."""

from pathlib import Path
import json
import re
import unittest

from evidence.grafana.check_live_targets import validate_targets


ROOT = Path(__file__).resolve().parents[1]


class SparkMonitoringConfigTests(unittest.TestCase):
    def service_block(self, service):
        compose = (ROOT / "docker/spark-cluster/compose.yaml").read_text(encoding="utf-8")
        match = re.search(
            rf"(?ms)^  {re.escape(service)}:\n(.*?)(?=^  [A-Za-z0-9_-]+:|^volumes:)",
            compose,
        )
        self.assertIsNotNone(match, f"missing Compose service {service}")
        return match.group(1)

    def test_prometheus_servlet_is_configured(self):
        metrics = ROOT / "docker/spark-cluster/conf/metrics.properties"
        contents = metrics.read_text(encoding="utf-8")

        self.assertIn(
            "*.sink.prometheusServlet.class=org.apache.spark.metrics.sink.PrometheusServlet",
            contents,
        )
        self.assertIn("*.sink.prometheusServlet.path=/metrics/prometheus", contents)

    def test_master_and_both_workers_mount_metrics_config_read_only(self):
        compose = (ROOT / "docker/spark-cluster/compose.yaml").read_text(encoding="utf-8")

        for service in ("spark-master", "spark-worker-1", "spark-worker-2"):
            match = re.search(
                rf"(?ms)^  {re.escape(service)}:\n(.*?)(?=^  [A-Za-z0-9_-]+:|^volumes:)",
                compose,
            )
            self.assertIsNotNone(match, f"missing Compose service {service}")
            self.assertRegex(
                match.group(1),
                r"\./conf/metrics\.properties:/opt/spark/conf/metrics\.properties:ro",
            )

    def test_two_worker_demo_enables_driver_executor_metrics(self):
        script = (ROOT / "evidence/spark_cluster/run_shuffle_demo.py").read_text(
            encoding="utf-8"
        )
        self.assertIn('.config("spark.ui.prometheus.enabled", "true")', script)

    def test_prometheus_and_grafana_are_opt_in_services(self):
        for service in ("prometheus", "grafana"):
            self.assertRegex(self.service_block(service), r"(?m)^    profiles:\s*\[\"monitoring\"\]")

    def test_grafana_is_loopback_only_and_uses_internal_prometheus(self):
        grafana = self.service_block("grafana")
        prometheus = self.service_block("prometheus")
        datasource = (ROOT / "dashboard/grafana/provisioning/datasources/prometheus.yml").read_text(
            encoding="utf-8"
        )

        self.assertIn('"127.0.0.1:3000:3000"', grafana)
        self.assertNotRegex(prometheus, r"(?m)^\s+- \"?(?:127\.0\.0\.1:)?\d+:9090:9090")
        self.assertIn("GF_SECURITY_ADMIN_PASSWORD: ${GRAFANA_ADMIN_PASSWORD:", grafana)
        self.assertIn("url: http://prometheus:9090", datasource)

    def test_prometheus_uses_observed_spark_paths_and_seven_day_retention(self):
        prometheus = self.service_block("prometheus")
        scrape = (ROOT / "docker/spark-cluster/prometheus/prometheus.yml").read_text(
            encoding="utf-8"
        )

        self.assertIn("prom/prometheus:v3.15.1", prometheus)
        self.assertIn("--storage.tsdb.retention.time=7d", prometheus)
        self.assertIn("spark-master:8080", scrape)
        self.assertIn("spark-worker-1:8081", scrape)
        self.assertIn("spark-worker-2:8081", scrape)
        self.assertIn("spark-client:4040", scrape)
        self.assertGreaterEqual(scrape.count("/metrics/prometheus"), 2)
        self.assertIn("/metrics/executors/prometheus", scrape)

    def test_dashboard_datasource_uid_matches_provisioned_source(self):
        datasource = (ROOT / "dashboard/grafana/provisioning/datasources/prometheus.yml").read_text(
            encoding="utf-8"
        )
        dashboard = json.loads(
            (ROOT / "dashboard/grafana/dashboards/spark-monitoring.json").read_text(
                encoding="utf-8"
            )
        )

        self.assertIn("uid: spark-prometheus", datasource)
        self.assertEqual(dashboard["uid"], "spark-cluster-monitoring")
        for panel in dashboard["panels"]:
            self.assertEqual(panel["datasource"]["uid"], "spark-prometheus")

    def test_dashboard_uses_driver_metrics_observed_from_spark_357(self):
        dashboard = json.loads(
            (ROOT / "dashboard/grafana/dashboards/spark-monitoring.json").read_text(
                encoding="utf-8"
            )
        )
        expressions = {
            target["expr"]
            for panel in dashboard["panels"]
            for target in panel.get("targets", [])
        }

        for metric in (
            "metrics_executor_activeTasks",
            "metrics_executor_completedTasks_total",
            "metrics_executor_totalInputBytes_bytes_total",
            "metrics_executor_totalShuffleRead_bytes_total",
            "metrics_executor_totalShuffleWrite_bytes_total",
            "metrics_executor_memoryUsed_bytes",
        ):
            self.assertTrue(
                any(metric in expression for expression in expressions),
                f"dashboard is missing observed Spark metric {metric}",
            )

    def test_dashboard_filters_executor_panels_by_selected_application(self):
        dashboard = json.loads(
            (ROOT / "dashboard/grafana/dashboards/spark-monitoring.json").read_text(
                encoding="utf-8"
            )
        )
        variables = dashboard.get("templating", {}).get("list", [])
        application = next((item for item in variables if item.get("name") == "application_id"), None)

        self.assertIsNotNone(application, "dashboard needs an application selector")
        self.assertIn("application_id", json.dumps(application))
        executor_panels = [
            panel
            for panel in dashboard["panels"]
            if any("metrics_executor_" in target.get("expr", "") for target in panel.get("targets", []))
        ]
        self.assertGreaterEqual(len(executor_panels), 5)
        for panel in executor_panels:
            for target in panel.get("targets", []):
                if "metrics_executor_" in target.get("expr", ""):
                    self.assertIn('application_id="$application_id"', target["expr"])

    def test_example_env_documents_grafana_password_placeholder(self):
        env_example = (ROOT / ".env.example").read_text(encoding="utf-8")
        self.assertRegex(env_example, r"(?m)^GRAFANA_ADMIN_PASSWORD=\S+$")

    def test_live_target_validator_requires_master_both_workers_and_driver_state(self):
        targets = [
            {"labels": {"job": "spark-master"}, "health": "up"},
            {"labels": {"job": "spark-workers"}, "health": "up"},
            {"labels": {"job": "spark-workers"}, "health": "up"},
            {"labels": {"job": "spark-driver"}, "health": "up"},
        ]

        summary = validate_targets(targets, expected_driver_state="active")
        self.assertEqual(summary["spark-master"], 1)
        self.assertEqual(summary["spark-workers"], 2)
        self.assertEqual(summary["driver_state"], "active")

    def test_live_target_validator_rejects_missing_worker_and_inactive_driver(self):
        targets = [
            {"labels": {"job": "spark-master"}, "health": "up"},
            {"labels": {"job": "spark-workers"}, "health": "up"},
            {"labels": {"job": "spark-driver"}, "health": "down"},
        ]

        with self.assertRaisesRegex(ValueError, "spark-workers: expected 2"):
            validate_targets(targets, expected_driver_state="active")


if __name__ == "__main__":
    unittest.main()
