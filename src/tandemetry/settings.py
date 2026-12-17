from collections.abc import Iterator
from typing import Annotated, Self

from pydantic import (
    BaseModel,
    Field,
    FilePath,
    HttpUrl,
    NonNegativeInt,
    PositiveFloat,
    PositiveInt,
    SecretStr,
    ValidationError,
    field_validator,
    model_validator,
)
from pydantic_settings import BaseSettings, SettingsConfigDict

ENV_PREFIX = "TANDEMETRY_"
ENV_NESTED_DELIMITER = "__"
MIN_METRICS_TOKEN_LENGTH = 32
MAX_PORT = 65535
SECONDS_PER_MINUTE = 60

Port = Annotated[int, Field(ge=1, le=MAX_PORT)]


class ClickHouseSettings(BaseModel):
    host: str = "localhost"
    port: PositiveInt = 8123
    username: str = "default"
    password: SecretStr = SecretStr("")
    database: str = "tandemetry"


class PostgresSettings(BaseModel):
    host: str = "localhost"
    port: Port = 5432
    username: str = "tandemetry"
    password: SecretStr = SecretStr("")
    database: str = "tandemetry"
    migration_lock_timeout_s: PositiveFloat = 5.0


class KafkaSettings(BaseModel):
    bootstrap_servers: str = "localhost:29092"
    events_topic: str = "events.normalized"
    consumer_group: str = "tandemetry-clickhouse"
    attribution_group: str = "tandemetry-attribution"
    raw_topic: str = "raw.github"
    normalizer_group: str = "tandemetry-normalizer"
    max_poll_interval_ms: PositiveInt = 300_000
    normalizer_max_poll_interval_ms: PositiveInt = 7_200_000
    max_message_bytes: PositiveInt = 33_554_432
    max_batch_records: PositiveInt = 500
    poll_timeout_ms: PositiveInt = 1000


class GitHubSettings(BaseModel):
    webhook_secret: SecretStr = SecretStr("")
    client_id: str = ""
    private_key: SecretStr = SecretStr("")
    api_url: str = "https://api.github.com"
    request_timeout_s: PositiveFloat = 10.0
    retry_initial_s: PositiveFloat = 1.0
    retry_max_s: PositiveFloat = 60.0
    rate_limit_max_wait_s: PositiveFloat = 3600.0
    batch_deadline_s: PositiveFloat = 6000.0


class RateLimitSettings(BaseModel):
    client_per_minute: NonNegativeInt = 120
    key_per_minute: NonNegativeInt = 60
    burst: PositiveInt = 20
    max_tracked_keys: PositiveInt = 100_000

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
    metrics_token: SecretStr = SecretStr("")
    metrics_default_weeks: PositiveInt = 12
    trusted_proxies: str = ""
    rate_limit: RateLimitSettings = RateLimitSettings()

    @field_validator("trusted_proxies")
    @classmethod
    def _named_proxies(cls, proxies: str) -> str:
        if "*" in proxies:
            raise ValueError("name the proxies: with * any client could choose its address")
        return proxies

    @field_validator("metrics_token")
    @classmethod
    def _long_enough(cls, token: SecretStr) -> SecretStr:
        if 0 < len(token.get_secret_value()) < MIN_METRICS_TOKEN_LENGTH:
            raise ValueError(f"needs {MIN_METRICS_TOKEN_LENGTH}+ characters")
        return token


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


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix=ENV_PREFIX, env_nested_delimiter=ENV_NESTED_DELIMITER
    )

    clickhouse: ClickHouseSettings = ClickHouseSettings()
    postgres: PostgresSettings = PostgresSettings()
    kafka: KafkaSettings = KafkaSettings()
    github: GitHubSettings = GitHubSettings()
    api: ApiSettings = ApiSettings()
    attribution: AttributionSettings = AttributionSettings()
    rework: ReworkSettings = ReworkSettings()
    observability: ObservabilitySettings = ObservabilitySettings()


def describe_settings_errors(error: ValidationError) -> Iterator[str]:
    """One line per invalid setting, naming its environment variable and never its value."""
    for problem in error.errors():
        name = ENV_NESTED_DELIMITER.join(str(part) for part in problem["loc"]).upper()
        yield f"{ENV_PREFIX}{name}: {problem['msg']}"
