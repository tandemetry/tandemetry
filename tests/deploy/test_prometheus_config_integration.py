import pytest

from tests.deploy.prometheus_tools import DEPLOY, MOUNTED, promtool

pytestmark = pytest.mark.integration

PROMETHEUS = DEPLOY / "prometheus"


def test_promtool_accepts_the_prometheus_config_and_its_rules() -> None:
    exit_code, output = promtool(PROMETHEUS, f"check config {MOUNTED}/prometheus.yml")
    assert exit_code == 0, output
    assert "1 rule files found" in output, output


def test_the_alert_rules_fire_on_trouble_and_stay_quiet_otherwise() -> None:
    exit_code, output = promtool(PROMETHEUS, "test rules tests/tandemetry.test.yml")
    assert exit_code == 0, output
