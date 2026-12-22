from pathlib import Path

import pytest
from pydantic import ValidationError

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


def test_settings_errors_name_the_variable_and_never_the_value(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TANDEMETRY_API__TRUSTED_PROXIES", "*leaked-secret")
    monkeypatch.setenv("TANDEMETRY_API__PORT", "eighty")
    with pytest.raises(ValidationError) as error:
        Settings()
    lines = sorted(describe_settings_errors(error.value))
    assert [line.split(":")[0] for line in lines] == [
        "TANDEMETRY_API__PORT",
        "TANDEMETRY_API__TRUSTED_PROXIES",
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


@pytest.fixture
def ca_file(tmp_path: Path) -> Path:
    path = tmp_path / "ca.crt"
    path.touch()
    return path


def test_transport_security_is_read_from_nested_environment(
    monkeypatch: pytest.MonkeyPatch, ca_file: Path
) -> None:
    monkeypatch.setenv("TANDEMETRY_KAFKA__SECURITY_PROTOCOL", "SASL_SSL")
    monkeypatch.setenv("TANDEMETRY_KAFKA__SASL_USERNAME", "tandemetry_consume")
    monkeypatch.setenv("TANDEMETRY_KAFKA__SASL_PASSWORD", "scram-secret")
    monkeypatch.setenv("TANDEMETRY_KAFKA__CA_FILE", str(ca_file))
    monkeypatch.setenv("TANDEMETRY_CLICKHOUSE__SECURE", "true")
    monkeypatch.setenv("TANDEMETRY_CLICKHOUSE__CA_FILE", str(ca_file))
    monkeypatch.setenv("TANDEMETRY_POSTGRES__SSL_MODE", "verify-full")
    monkeypatch.setenv("TANDEMETRY_POSTGRES__CA_FILE", str(ca_file))
    settings = Settings()
    assert settings.kafka.security_protocol == "SASL_SSL"
    assert settings.kafka.sasl_mechanism == "SCRAM-SHA-512"
    assert settings.kafka.ca_file == ca_file
    assert "scram-secret" not in repr(settings.kafka)
    assert settings.clickhouse.secure
    assert settings.postgres.ssl_mode == "verify-full"


def test_transport_is_plaintext_unless_configured() -> None:
    settings = Settings()
    assert settings.kafka.security_protocol == "PLAINTEXT"
    assert not settings.clickhouse.secure
    assert settings.postgres.ssl_mode == "prefer"


@pytest.mark.parametrize("missing", ["SASL_USERNAME", "SASL_PASSWORD"])
def test_sasl_without_credentials_fails_settings(
    monkeypatch: pytest.MonkeyPatch, missing: str
) -> None:
    monkeypatch.setenv("TANDEMETRY_KAFKA__SECURITY_PROTOCOL", "SASL_SSL")
    for credential in {"SASL_USERNAME", "SASL_PASSWORD"} - {missing}:
        monkeypatch.setenv(f"TANDEMETRY_KAFKA__{credential}", "set")
    with pytest.raises(ValidationError, match="SASL_SSL needs sasl_username and sasl_password"):
        Settings()


@pytest.mark.parametrize(
    ("store", "message"),
    [
        ("KAFKA", "ca_file needs security_protocol SASL_SSL"),
        ("CLICKHOUSE", "ca_file needs secure"),
        ("POSTGRES", "ca_file needs ssl_mode verify-full"),
    ],
)
def test_a_ca_the_transport_would_never_use_fails_settings(
    monkeypatch: pytest.MonkeyPatch, ca_file: Path, store: str, message: str
) -> None:
    monkeypatch.setenv(f"TANDEMETRY_{store}__CA_FILE", str(ca_file))
    with pytest.raises(ValidationError, match=message):
        Settings()


def test_postgres_require_with_a_ca_fails_settings(
    monkeypatch: pytest.MonkeyPatch, ca_file: Path
) -> None:
    monkeypatch.setenv("TANDEMETRY_POSTGRES__SSL_MODE", "require")
    monkeypatch.setenv("TANDEMETRY_POSTGRES__CA_FILE", str(ca_file))
    with pytest.raises(ValidationError, match="ca_file needs ssl_mode verify-full"):
        Settings()


@pytest.mark.parametrize("days", [0, 90, 365, 3650])
def test_events_are_kept_forever_or_for_at_least_the_minimum(
    monkeypatch: pytest.MonkeyPatch, days: int
) -> None:
    assert Settings().retention.events_days == 0
    monkeypatch.setenv("TANDEMETRY_RETENTION__EVENTS_DAYS", str(days))
    assert Settings().retention.events_days == days


@pytest.mark.parametrize("days", ["-1", "1", "89", "3651", "36500", ""])
def test_a_retention_that_would_empty_the_reports_fails_settings(
    monkeypatch: pytest.MonkeyPatch, days: str
) -> None:
    monkeypatch.setenv("TANDEMETRY_RETENTION__EVENTS_DAYS", days)
    with pytest.raises(ValidationError, match="events_days"):
        Settings()


WEBHOOK_VARIABLE = "TANDEMETRY_REPORT__SLACK__WEBHOOK_URL"


def test_report_settings_are_read_from_nested_environment_and_hide_their_secrets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TANDEMETRY_REPORT__API_URL", "http://serve:8000")
    monkeypatch.setenv("TANDEMETRY_REPORT__API_KEY", "tdm_reader01_key")
    monkeypatch.setenv(WEBHOOK_VARIABLE, "https://hooks.slack.test/services/T0/B0/hidden\n")
    report = Settings().report
    assert str(report.api_url) == "http://serve:8000/"
    assert report.api_key.get_secret_value() == "tdm_reader01_key"
    assert report.slack.webhook_url is not None
    url = str(report.slack.webhook_url.get_secret_value())
    assert url == "https://hooks.slack.test/services/T0/B0/hidden"
    assert "hidden" not in repr(report) and "reader01" not in repr(report)


@pytest.mark.parametrize("host", ["localhost", "127.0.0.1", "[::1]"])
def test_a_plain_http_webhook_is_accepted_on_this_host_only(
    host: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(WEBHOOK_VARIABLE, f"http://{host}:9999/hook")
    assert Settings().report.slack.webhook_url is not None


@pytest.mark.parametrize(
    "url",
    [
        "http://hooks.slack.test/hidden",
        "http://localhost.evil.test/hidden",
        "ftp://hooks.slack.test/hidden",
        "hidden",
        "",
    ],
)
def test_an_unusable_webhook_is_refused_without_showing_it(
    url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(WEBHOOK_VARIABLE, url)
    with pytest.raises(ValidationError) as failure:
        Settings()
    (line,) = describe_settings_errors(failure.value)
    assert line.startswith(f"{WEBHOOK_VARIABLE}: ")
    assert "hidden" not in line


def test_redis_is_off_by_default_and_read_from_nested_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert Settings().redis.host == ""
    monkeypatch.setenv("TANDEMETRY_REDIS__HOST", "redis")
    monkeypatch.setenv("TANDEMETRY_REDIS__PASSWORD", "hidden")
    monkeypatch.setenv("TANDEMETRY_API__RATE_LIMIT__ON_REDIS_FAILURE", "closed")
    settings = Settings()
    assert settings.redis.host == "redis"
    assert settings.api.rate_limit.on_redis_failure == "closed"
    assert "hidden" not in repr(settings)


@pytest.mark.parametrize(
    ("variable", "value"),
    [
        ("TANDEMETRY_REDIS__KEY_PREFIX", "a*"),
        ("TANDEMETRY_REDIS__KEY_PREFIX", ""),
        ("TANDEMETRY_API__RATE_LIMIT__ON_REDIS_FAILURE", "open"),
        ("TANDEMETRY_API__RATE_LIMIT__BURST", "1000001"),
    ],
)
def test_an_unusable_rate_limit_store_setting_names_its_variable(
    variable: str, value: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(variable, value)
    with pytest.raises(ValidationError) as failure:
        Settings()
    (line,) = describe_settings_errors(failure.value)
    assert line.startswith(f"{variable}: ")


def test_a_redis_ca_without_tls_fails_settings(
    ca_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("TANDEMETRY_REDIS__CA_FILE", str(ca_file))
    with pytest.raises(ValidationError, match="ca_file needs secure"):
        Settings()
