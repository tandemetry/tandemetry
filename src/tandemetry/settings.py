from collections.abc import Iterator
from typing import Annotated, Literal, Self

from pydantic import (
    BaseModel,
    Field,
    FilePath,
    HttpUrl,
    NonNegativeInt,
    PositiveFloat,
    PositiveInt,
    Secret,
    SecretStr,
    ValidationError,
    field_validator,
    model_validator,
)
from pydantic_settings import BaseSettings, SettingsConfigDict

ENV_PREFIX = "TANDEMETRY_"
ENV_NESTED_DELIMITER = "__"
MAX_PORT = 65535
SECONDS_PER_MINUTE = 60
MIN_EVENT_RETENTION_DAYS = 90
MAX_EVENT_RETENTION_DAYS = 3650
MAX_BURST = 1_000_000
LOOPBACK_HOSTS = frozenset(("localhost", "127.0.0.1", "[::1]"))

Port = Annotated[int, Field(ge=1, le=MAX_PORT)]


class ClickHouseSettings(BaseModel):
    host: str = "localhost"
    port: PositiveInt = 8123
    username: str = "default"
    password: SecretStr = SecretStr("")
    database: str = "tandemetry"
    secure: bool = False
    ca_file: FilePath | None = None

    @model_validator(mode="after")
    def _ca_with_tls(self) -> Self:
        if self.ca_file is not None and not self.secure:
            raise ValueError("ca_file needs secure: without TLS the CA is never used")
        return self


class PostgresSettings(BaseModel):
    host: str = "localhost"
    port: Port = 5432
    username: str = "tandemetry"
    password: SecretStr = SecretStr("")
    database: str = "tandemetry"
    migration_lock_timeout_s: PositiveFloat = 5.0
    ssl_mode: Literal["prefer", "require", "verify-full"] = "prefer"
    ca_file: FilePath | None = None

    @model_validator(mode="after")
    def _ca_with_verification(self) -> Self:
        if self.ca_file is not None and self.ssl_mode != "verify-full":
            raise ValueError("ca_file needs ssl_mode verify-full: only it checks the certificate")
        return self


class RedisSettings(BaseModel):
    host: str = ""
    port: Port = 6379
    username: str = ""
    password: SecretStr = SecretStr("")
    secure: bool = False
    ca_file: FilePath | None = None
    key_prefix: str = Field(default="tandemetry", pattern=r"^[\w.-]+$")
    timeout_s: PositiveFloat = 0.25
    retry_interval_s: PositiveFloat = 5.0

    @model_validator(mode="after")
    def _ca_with_tls(self) -> Self:
        if self.ca_file is not None and not self.secure:
            raise ValueError("ca_file needs secure: without TLS the CA is never used")
        return self


class KafkaSettings(BaseModel):
    bootstrap_servers: str = "localhost:29092"
    events_topic: str = "events.normalized"
    events_dead_letter_topic: str = "events.normalized.dlq"
    consumer_group: str = "tandemetry-clickhouse"
    attribution_group: str = "tandemetry-attribution"
    raw_topic: str = "raw.github"
    raw_dead_letter_topic: str = "raw.github.dlq"
    normalizer_group: str = "tandemetry-normalizer"
    replay_group: str = "tandemetry-replay"
    max_poll_interval_ms: PositiveInt = 300_000
    normalizer_max_poll_interval_ms: PositiveInt = 7_200_000
    max_message_bytes: PositiveInt = 33_554_432
    max_batch_records: PositiveInt = 500
    poll_timeout_ms: PositiveInt = 1000
    security_protocol: Literal["PLAINTEXT", "SASL_SSL"] = "PLAINTEXT"
    sasl_mechanism: Literal["SCRAM-SHA-256", "SCRAM-SHA-512"] = "SCRAM-SHA-512"
    sasl_username: str = ""
    sasl_password: SecretStr = SecretStr("")
    ca_file: FilePath | None = None

    @model_validator(mode="after")
    def _secured_consistently(self) -> Self:
        if self.security_protocol == "PLAINTEXT":
            if self.ca_file is not None:
                raise ValueError("ca_file needs security_protocol SASL_SSL")
            return self
        if not self.sasl_username or not self.sasl_password.get_secret_value():
            raise ValueError("SASL_SSL needs sasl_username and sasl_password")
        return self


class GitHubSettings(BaseModel):
    webhook_secret: SecretStr = SecretStr("")
    client_id: str = ""
    private_key: SecretStr = SecretStr("")
    verify_app: bool = True
    api_url: str = "https://api.github.com"
    request_timeout_s: PositiveFloat = 10.0
    retry_initial_s: PositiveFloat = 1.0
    retry_max_s: PositiveFloat = 60.0
    rate_limit_max_wait_s: PositiveFloat = 3600.0
    batch_deadline_s: PositiveFloat = 6000.0
    replay_window_h: PositiveFloat = 24.0
    replay_timeout_s: PositiveFloat = 2.0
    delivery_purge_interval_s: PositiveFloat = 3600.0


class RateLimitSettings(BaseModel):
    client_per_minute: NonNegativeInt = 120
    key_per_minute: NonNegativeInt = 60
    burst: Annotated[int, Field(ge=1, le=MAX_BURST)] = 20
    max_tracked_keys: PositiveInt = 100_000
    on_redis_failure: Literal["local", "closed"] = "local"

    @model_validator(mode="after")
    def _burst_covers_a_second(self) -> Self:
        fastest = max(self.client_per_minute, self.key_per_minute)
        if self.burst * SECONDS_PER_MINUTE < fastest:
            raise ValueError("burst must cover at least one second of the fastest tier")
        return self


class ApiSettings(BaseModel):
    host: str = "127.0.0.1"
    port: Port = 8000
    max_body_bytes: PositiveInt = 26_214_400
    metrics_default_weeks: PositiveInt = 12
    trusted_proxies: str = ""
    rate_limit: RateLimitSettings = RateLimitSettings()

    @field_validator("trusted_proxies")
    @classmethod
    def _named_proxies(cls, proxies: str) -> str:
        if "*" in proxies:
            raise ValueError("name the proxies: with * any client could choose its address")
        return proxies


class ObservabilitySettings(BaseModel):
    metrics_host: str = "127.0.0.1"
    metrics_port: Port | None = None
    otlp_endpoint: HttpUrl | None = None


class AttributionSettings(BaseModel):
    custom_catalog: FilePath | None = None


class ReworkSettings(BaseModel):
    custom_ignored_paths: FilePath | None = None
    replace_built_in_ignores: bool = False

    @model_validator(mode="after")
    def _replaces_with_a_custom_list(self) -> Self:
        if self.replace_built_in_ignores and self.custom_ignored_paths is None:
            raise ValueError("replace_built_in_ignores needs custom_ignored_paths")
        return self


class RetentionSettings(BaseModel):
    events_days: NonNegativeInt = 0

    @field_validator("events_days")
    @classmethod
    def _never_empties_the_reports(cls, days: int) -> int:
        if days and not MIN_EVENT_RETENTION_DAYS <= days <= MAX_EVENT_RETENTION_DAYS:
            raise ValueError(
                f"use 0 to keep events forever, or "
                f"{MIN_EVENT_RETENTION_DAYS} to {MAX_EVENT_RETENTION_DAYS} days"
            )
        return days


class SlackSettings(BaseModel):
    webhook_url: Secret[HttpUrl] | None = None
    timeout_s: PositiveFloat = 10.0

    @field_validator("webhook_url")
    @classmethod
    def _encrypted_off_this_host(cls, secret: Secret[HttpUrl] | None) -> Secret[HttpUrl] | None:
        if secret is not None:
            url = secret.get_secret_value()
            if url.scheme != "https" and url.host not in LOOPBACK_HOSTS:
                raise ValueError("use https: the URL itself is the credential")
        return secret


class ReportSettings(BaseModel):
    api_url: HttpUrl = HttpUrl("http://127.0.0.1:8000")
    api_key: SecretStr = SecretStr("")
    api_timeout_s: PositiveFloat = 75.0
    slack: SlackSettings = SlackSettings()


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix=ENV_PREFIX, env_nested_delimiter=ENV_NESTED_DELIMITER
    )

    clickhouse: ClickHouseSettings = ClickHouseSettings()
    postgres: PostgresSettings = PostgresSettings()
    redis: RedisSettings = RedisSettings()
    kafka: KafkaSettings = KafkaSettings()
    github: GitHubSettings = GitHubSettings()
    api: ApiSettings = ApiSettings()
    attribution: AttributionSettings = AttributionSettings()
    rework: ReworkSettings = ReworkSettings()
    retention: RetentionSettings = RetentionSettings()
    observability: ObservabilitySettings = ObservabilitySettings()
    report: ReportSettings = ReportSettings()


def describe_settings_errors(error: ValidationError) -> Iterator[str]:
    """One line per invalid setting, naming its environment variable and never its value."""
    for problem in error.errors():
        name = ENV_NESTED_DELIMITER.join(str(part) for part in problem["loc"]).upper()
        yield f"{ENV_PREFIX}{name}: {problem['msg']}"
