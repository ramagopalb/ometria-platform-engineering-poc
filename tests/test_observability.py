"""
Tests for Prometheus/Grafana observability configuration:
alert rules, SLO definitions, dashboard provisioning.
"""
import pytest
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from observability.prometheus_config import (
    PrometheusAlertRule, OmetriaAlertRules, AlertSeverity,
    SLODefinition, SLOType, OmetriaSLOs,
    GrafanaDashboardConfig, build_ometria_kafka_dashboard,
)


# ===== PrometheusAlertRule tests =====

class TestPrometheusAlertRule:
    def _valid_rule(self, **kwargs):
        defaults = dict(
            name="TestAlert",
            expr='up == 0',
            duration="5m",
            severity=AlertSeverity.CRITICAL.value,
            summary="Service is down",
            description="The service has been down for 5 minutes.",
        )
        defaults.update(kwargs)
        return PrometheusAlertRule(**defaults)

    def test_valid_rule_passes(self):
        rule = self._valid_rule()
        assert rule.validate() == []

    def test_invalid_name_fails(self):
        rule = self._valid_rule(name="123-invalid")
        errors = rule.validate()
        assert any("name" in e.lower() for e in errors)

    def test_empty_expr_fails(self):
        rule = self._valid_rule(expr="")
        errors = rule.validate()
        assert any("expression" in e.lower() for e in errors)

    def test_invalid_duration_format_fails(self):
        rule = self._valid_rule(duration="5 minutes")
        errors = rule.validate()
        assert any("duration" in e.lower() for e in errors)

    def test_valid_durations(self):
        for dur in ["30s", "5m", "1h", "2d"]:
            rule = self._valid_rule(duration=dur)
            assert rule.validate() == [], f"Duration '{dur}' should be valid"

    def test_invalid_severity_fails(self):
        rule = self._valid_rule(severity="emergency")
        errors = rule.validate()
        assert any("severity" in e.lower() for e in errors)

    def test_empty_summary_fails(self):
        rule = self._valid_rule(summary="")
        errors = rule.validate()
        assert any("summary" in e.lower() for e in errors)

    def test_to_dict_structure(self):
        rule = self._valid_rule()
        d = rule.to_dict()
        assert "alert" in d
        assert "expr" in d
        assert "for" in d
        assert "labels" in d
        assert "annotations" in d

    def test_to_dict_severity_in_labels(self):
        rule = self._valid_rule(severity="warning")
        d = rule.to_dict()
        assert d["labels"]["severity"] == "warning"

    def test_to_dict_summary_in_annotations(self):
        rule = self._valid_rule()
        d = rule.to_dict()
        assert d["annotations"]["summary"] == "Service is down"


# ===== OmetriaAlertRules tests =====

class TestOmetriaAlertRules:
    def test_kafka_lag_critical_rule_valid(self):
        rule = OmetriaAlertRules.kafka_consumer_lag_critical()
        assert rule.validate() == []
        assert rule.severity == AlertSeverity.CRITICAL.value

    def test_kafka_lag_warning_rule_valid(self):
        rule = OmetriaAlertRules.kafka_consumer_lag_warning()
        assert rule.validate() == []
        assert rule.severity == AlertSeverity.WARNING.value

    def test_pod_crash_looping_rule_valid(self):
        rule = OmetriaAlertRules.pod_crash_looping()
        assert rule.validate() == []

    def test_high_error_rate_rule_valid(self):
        rule = OmetriaAlertRules.high_error_rate()
        assert rule.validate() == []
        assert rule.severity == AlertSeverity.CRITICAL.value

    def test_rds_connection_rule_valid(self):
        rule = OmetriaAlertRules.rds_connection_exhaustion()
        assert rule.validate() == []
        assert rule.severity == AlertSeverity.WARNING.value

    def test_node_memory_rule_valid(self):
        rule = OmetriaAlertRules.node_memory_pressure()
        assert rule.validate() == []

    def test_get_all_rules_returns_list(self):
        rules = OmetriaAlertRules.get_all_rules()
        assert len(rules) == 6

    def test_all_rules_are_valid(self):
        for rule in OmetriaAlertRules.get_all_rules():
            errors = rule.validate()
            assert errors == [], f"Rule '{rule.name}' has errors: {errors}"

    def test_kafka_rules_have_team_label(self):
        for rule in [OmetriaAlertRules.kafka_consumer_lag_critical(),
                     OmetriaAlertRules.kafka_consumer_lag_warning()]:
            assert rule.labels.get("team") == "platform"

    def test_all_rules_have_unique_names(self):
        rules = OmetriaAlertRules.get_all_rules()
        names = [r.name for r in rules]
        assert len(names) == len(set(names))


# ===== SLODefinition tests =====

class TestSLODefinition:
    def _valid_slo(self, **kwargs):
        defaults = dict(
            name="test_slo",
            service="my-service",
            slo_type=SLOType.AVAILABILITY.value,
            target=0.999,
            window_days=28,
            good_query='sum(rate(http_requests_total{status!~"5.."}[5m]))',
            total_query='sum(rate(http_requests_total[5m]))',
            description="Test SLO",
        )
        defaults.update(kwargs)
        return SLODefinition(**defaults)

    def test_valid_slo_passes(self):
        slo = self._valid_slo()
        assert slo.validate() == []

    def test_target_zero_fails(self):
        slo = self._valid_slo(target=0.0)
        errors = slo.validate()
        assert any("target" in e.lower() for e in errors)

    def test_target_one_fails(self):
        slo = self._valid_slo(target=1.0)
        errors = slo.validate()
        assert any("target" in e.lower() for e in errors)

    def test_invalid_slo_type_fails(self):
        slo = self._valid_slo(slo_type="speed")
        errors = slo.validate()
        assert any("type" in e.lower() for e in errors)

    def test_invalid_window_days_fails(self):
        slo = self._valid_slo(window_days=15)
        errors = slo.validate()
        assert any("window" in e.lower() for e in errors)

    def test_valid_window_days(self):
        for days in [7, 14, 28, 30]:
            slo = self._valid_slo(window_days=days)
            assert slo.validate() == []

    def test_empty_good_query_fails(self):
        slo = self._valid_slo(good_query="")
        errors = slo.validate()
        assert any("good_query" in e for e in errors)

    def test_error_budget_minutes_calculation(self):
        slo = self._valid_slo(target=0.99, window_days=28)
        expected = 28 * 24 * 60 * 0.01
        assert abs(slo.error_budget_minutes - expected) < 0.01

    def test_compliance_ratio_expr_contains_queries(self):
        slo = self._valid_slo()
        expr = slo.compliance_ratio_expr
        assert slo.good_query in expr
        assert slo.total_query in expr


# ===== OmetriaSLOs tests =====

class TestOmetriaSLOs:
    def test_event_ingestion_slo_valid(self):
        slo = OmetriaSLOs.event_ingestion_availability()
        assert slo.validate() == []
        assert slo.target == 0.999

    def test_campaign_trigger_slo_valid(self):
        slo = OmetriaSLOs.campaign_trigger_latency()
        assert slo.validate() == []
        assert slo.slo_type == SLOType.LATENCY.value

    def test_data_pipeline_slo_valid(self):
        slo = OmetriaSLOs.data_pipeline_throughput()
        assert slo.validate() == []
        assert slo.slo_type == SLOType.THROUGHPUT.value

    def test_get_all_slos_returns_list(self):
        slos = OmetriaSLOs.get_all_slos()
        assert len(slos) == 3

    def test_all_slos_valid(self):
        for slo in OmetriaSLOs.get_all_slos():
            errors = slo.validate()
            assert errors == [], f"SLO '{slo.name}' has errors: {errors}"

    def test_event_ingestion_error_budget(self):
        slo = OmetriaSLOs.event_ingestion_availability()
        budget_minutes = slo.error_budget_minutes
        assert budget_minutes > 0
        assert budget_minutes < 60 * 24 * 28  # Less than full window


# ===== GrafanaDashboardConfig tests =====

class TestGrafanaDashboardConfig:
    def setup_method(self):
        self.dash = GrafanaDashboardConfig(
            title="Test Dashboard",
            uid="test-dash-01",
            description="Test",
        )

    def test_valid_dashboard_passes(self):
        self.dash.add_stat_panel("Uptime", "up")
        assert self.dash.validate() == []

    def test_empty_title_fails(self):
        dash = GrafanaDashboardConfig(title="", uid="test-dash-01")
        dash.add_stat_panel("Panel", "up")
        errors = dash.validate()
        assert any("title" in e.lower() for e in errors)

    def test_invalid_uid_fails(self):
        dash = GrafanaDashboardConfig(title="My Dash", uid="UPPER CASE!")
        dash.add_stat_panel("Panel", "up")
        errors = dash.validate()
        assert any("UID" in e or "uid" in e for e in errors)

    def test_no_panels_fails(self):
        errors = self.dash.validate()
        assert any("panel" in e.lower() for e in errors)

    def test_add_stat_panel(self):
        self.dash.add_stat_panel("Active Consumers", "kafka_consumer_count")
        assert len(self.dash.panels) == 1
        assert self.dash.panels[0]["type"] == "stat"

    def test_add_timeseries_panel(self):
        self.dash.add_timeseries_panel(
            "Request Rate",
            [{"expr": "rate(requests[5m])", "legend": "{{service}}"}]
        )
        assert self.dash.panels[0]["type"] == "timeseries"

    def test_panel_ids_are_unique(self):
        self.dash.add_stat_panel("Panel 1", "up")
        self.dash.add_stat_panel("Panel 2", "down")
        self.dash.add_timeseries_panel("Panel 3", [{"expr": "metric"}])
        ids = [p["id"] for p in self.dash.panels]
        assert len(ids) == len(set(ids))

    def test_to_dict_structure(self):
        self.dash.add_stat_panel("Test", "up")
        d = self.dash.to_dict()
        assert "title" in d
        assert "uid" in d
        assert "panels" in d
        assert "schemaVersion" in d

    def test_chaining_returns_self(self):
        result = self.dash.add_stat_panel("P1", "up")
        assert result is self.dash

    def test_add_stat_panel_with_thresholds(self):
        self.dash.add_stat_panel(
            "Lag",
            "kafka_consumer_lag",
            thresholds=[
                {"value": 0, "color": "green"},
                {"value": 1000, "color": "red"},
            ]
        )
        panel = self.dash.panels[0]
        assert "thresholds" in panel["fieldConfig"]["defaults"]


# ===== build_ometria_kafka_dashboard tests =====

class TestBuildOmetriaKafkaDashboard:
    def test_dashboard_builds_successfully(self):
        dash = build_ometria_kafka_dashboard()
        assert dash is not None

    def test_dashboard_has_correct_title(self):
        dash = build_ometria_kafka_dashboard()
        assert "Kafka" in dash.title

    def test_dashboard_has_panels(self):
        dash = build_ometria_kafka_dashboard()
        assert len(dash.panels) > 0

    def test_dashboard_is_valid(self):
        dash = build_ometria_kafka_dashboard()
        errors = dash.validate()
        assert errors == []

    def test_dashboard_to_dict_is_complete(self):
        dash = build_ometria_kafka_dashboard()
        d = dash.to_dict()
        assert d["uid"] == "ometria-kafka-lag"
        assert len(d["panels"]) >= 3
