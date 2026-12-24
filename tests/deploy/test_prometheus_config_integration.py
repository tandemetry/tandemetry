import pytest

from tests.deploy.prometheus_tools import DEPLOY, MOUNTED, prometheus_files, promtool

pytestmark = pytest.mark.integration


def test_promtool_accepts_the_prometheus_config_and_its_rules() -> None:
    exit_code, output = promtool(prometheus_files(), f"check config {MOUNTED}/prometheus.yml")
    assert exit_code == 0, output
    assert "1 rule files found" in output, output


def test_the_alert_rules_fire_on_trouble_and_stay_quiet_otherwise() -> None:
    exit_code, output = promtool(
        {DEPLOY: "/deploy"}, "test rules tandemetry.test.yml", "/deploy/prometheus/tests"
    )
    assert exit_code == 0, output
