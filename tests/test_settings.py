from pathlib import Path

import pytest
from pydantic import SecretStr, ValidationError

from tandemetry.settings import ApiSettings, RateLimitSettings, Settings, describe_settings_errors


def test_clickhouse_settings_are_read_from_nested_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TANDEMETRY_CLICKHOUSE__PORT", "18123")
    monkeypatch.setenv("TANDEMETRY_CLICKHOUSE__PASSWORD", "secret")
    clickhouse = Settings().clickhouse
    assert clickhouse.port == 18123
    assert clickhouse.password.get_secret_value() == "secret"
    assert "secret" not in repr(clickhouse)


def test_kafka_settings_are_read_from_nested_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TANDEMETRY_KAFKA__BOOTSTRAP_SERVERS", "kafka:9092")
    monkeypatch.setenv("TANDEMETRY_KAFKA__EVENTS_TOPIC", "custom.events")
    monkeypatch.setenv("TANDEMETRY_KAFKA__CONSUMER_GROUP", "custom-group")
    monkeypatch.setenv("TANDEMETRY_KAFKA__MAX_BATCH_RECORDS", "50")
    monkeypatch.setenv("TANDEMETRY_KAFKA__POLL_TIMEOUT_MS", "250")
    kafka = Settings().kafka
    assert kafka.bootstrap_servers == "kafka:9092"
    assert kafka.events_topic == "custom.events"
    assert kafka.consumer_group == "custom-group"
    assert kafka.max_batch_records == 50
    assert kafka.poll_timeout_ms == 250


def test_github_and_api_settings_are_read_from_nested_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TANDEMETRY_GITHUB__WEBHOOK_SECRET", "hook-key")
    monkeypatch.setenv("TANDEMETRY_GITHUB__CLIENT_ID", "Iv1.client")
    monkeypatch.setenv("TANDEMETRY_GITHUB__PRIVATE_KEY", "-----BEGIN PRIVATE KEY-----\nabc")
    monkeypatch.setenv("TANDEMETRY_API__PORT", "9000")
    monkeypatch.setenv("TANDEMETRY_API__RATE_LIMIT__CLIENT_PER_MINUTE", "0")
    monkeypatch.setenv("TANDEMETRY_API__TRUSTED_PROXIES", "10.0.0.0/8")
    settings = Settings()
    assert settings.github.webhook_secret.get_secret_value() == "hook-key"
    assert settings.github.client_id == "Iv1.client"
    assert settings.github.private_key.get_secret_value().endswith("\nabc")
    assert settings.api.port == 9000
    assert settings.api.rate_limit.client_per_minute == 0
    assert settings.api.trusted_proxies == "10.0.0.0/8"
    assert "hook-key" not in repr(settings.github)
    assert "abc" not in repr(settings.github)


def test_custom_catalog_is_read_from_nested_environment(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    catalog = tmp_path / "custom.yaml"
    catalog.touch()
    monkeypatch.setenv("TANDEMETRY_ATTRIBUTION__CUSTOM_CATALOG", str(catalog))
    assert Settings().attribution.custom_catalog == catalog


def test_missing_custom_catalog_fails_settings(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("TANDEMETRY_ATTRIBUTION__CUSTOM_CATALOG", str(tmp_path / "absent.yaml"))
    with pytest.raises(ValidationError):
        Settings()


@pytest.mark.parametrize("token", ["", "t" * 32])
def test_metrics_token_is_empty_or_long_enough(token: str) -> None:
    assert ApiSettings(metrics_token=SecretStr(token)).metrics_token.get_secret_value() == token


def test_a_short_metrics_token_is_rejected() -> None:
    with pytest.raises(ValidationError, match="needs 32"):
        ApiSettings(metrics_token=SecretStr("short"))


def test_settings_errors_name_the_variable_and_never_the_value(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TANDEMETRY_API__METRICS_TOKEN", "leaked-secret")
    monkeypatch.setenv("TANDEMETRY_API__PORT", "eighty")
    with pytest.raises(ValidationError) as error:
        Settings()
    lines = sorted(describe_settings_errors(error.value))
    assert [line.split(":")[0] for line in lines] == [
        "TANDEMETRY_API__METRICS_TOKEN",
        "TANDEMETRY_API__PORT",
    ]
    assert not any("leaked-secret" in line or "eighty" in line for line in lines)


def test_custom_rework_ignores_may_replace_the_built_in_list(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    ignored = tmp_path / "ignored.yaml"
    ignored.touch()
    monkeypatch.setenv("TANDEMETRY_REWORK__CUSTOM_IGNORED_PATHS", str(ignored))
    monkeypatch.setenv("TANDEMETRY_REWORK__REPLACE_BUILT_IN_IGNORES", "true")
    assert Settings().rework.replace_built_in_ignores


def test_replacing_the_built_in_rework_ignores_needs_a_custom_list(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TANDEMETRY_REWORK__REPLACE_BUILT_IN_IGNORES", "true")
    with pytest.raises(ValidationError, match="needs custom_ignored_paths"):
        Settings()


def test_metrics_are_off_by_default_and_bind_localhost() -> None:
    observability = Settings().observability
    assert (observability.metrics_host, observability.metrics_port) == ("127.0.0.1", None)


def test_metrics_port_is_read_from_nested_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TANDEMETRY_OBSERVABILITY__METRICS_PORT", "9464")
    assert Settings().observability.metrics_port == 9464


@pytest.mark.parametrize("port", ["0", "65536"])
def test_a_metrics_port_outside_the_tcp_range_names_its_variable(
    monkeypatch: pytest.MonkeyPatch, port: str
) -> None:
    monkeypatch.setenv("TANDEMETRY_OBSERVABILITY__METRICS_PORT", port)
    with pytest.raises(ValidationError) as error:
        Settings()
    (line,) = describe_settings_errors(error.value)
    assert line.startswith("TANDEMETRY_OBSERVABILITY__METRICS_PORT:")


def test_trusted_proxies_must_be_named() -> None:
    with pytest.raises(ValidationError, match="name the proxies"):
        ApiSettings(trusted_proxies="10.0.0.1,*")


def test_the_burst_must_cover_a_second_of_the_fastest_tier() -> None:
    with pytest.raises(ValidationError, match="burst must cover"):
        RateLimitSettings(client_per_minute=6000, burst=99)
    assert RateLimitSettings(client_per_minute=6000, burst=100).burst == 100


def test_traces_are_off_by_default_and_exported_to_a_configured_endpoint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert Settings().observability.otlp_endpoint is None
    monkeypatch.setenv("TANDEMETRY_OBSERVABILITY__OTLP_ENDPOINT", "http://tempo:4318")
    assert str(Settings().observability.otlp_endpoint) == "http://tempo:4318/"


def test_an_otlp_endpoint_must_be_an_http_url(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TANDEMETRY_OBSERVABILITY__OTLP_ENDPOINT", "tempo:4318")
    with pytest.raises(ValidationError) as error:
        Settings()
    [line] = describe_settings_errors(error.value)
    assert line.startswith("TANDEMETRY_OBSERVABILITY__OTLP_ENDPOINT:")
