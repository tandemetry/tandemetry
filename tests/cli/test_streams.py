import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import UUID

import pytest
from opentelemetry.trace import Tracer
from pydantic import SecretStr

from tandemetry.attribution.engine import AttributionEngine
from tandemetry.cli.base import CommandError
from tandemetry.cli.streams import (
    AttributeCommand,
    ConsumeCommand,
    MigrateCommand,
    PublishSampleCommand,
)
from tandemetry.events.ports import PublishMetrics
from tandemetry.events.sample import SAMPLE_EVENT
from tandemetry.settings import (
    AttributionSettings,
    ClickHouseSettings,
    KafkaSettings,
    PostgresSettings,
    RetentionSettings,
    ReworkSettings,
)
from tests.cli.support import NO_ARGUMENTS, NullSink, open_null_sink, postgres_unchanged
from tests.fakes import FakeEventPublisher, FakeMetrics, open_no_op_tracer


def test_migrate_reports_unreachable_clickhouse(unused_tcp_port: int) -> None:
    settings = ClickHouseSettings(port=unused_tcp_port, password=SecretStr("secret"))
    with pytest.raises(CommandError, match=f"ClickHouse at localhost:{unused_tcp_port}") as error:
        asyncio.run(
            MigrateCommand(
                settings,
                ReworkSettings(),
                RetentionSettings(),
                PostgresSettings(),
                postgres_unchanged,
            ).run(NO_ARGUMENTS)
        )
    assert "secret" not in str(error.value)


def test_migrate_reports_an_invalid_rework_ignore_list(
    tmp_path: Path, unused_tcp_port: int
) -> None:
    custom = tmp_path / "ignored.yaml"
    custom.write_text("paths: ['[ab].lock']", encoding="utf-8")
    settings = ClickHouseSettings(port=unused_tcp_port)
    command = MigrateCommand(
        settings,
        ReworkSettings(custom_ignored_paths=custom),
        RetentionSettings(),
        PostgresSettings(),
        postgres_unchanged,
    )
    with pytest.raises(CommandError, match="invalid rework ignore list"):
        asyncio.run(command.run(NO_ARGUMENTS))


def test_publish_sample_publishes_the_sample_event(capsys: pytest.CaptureFixture[str]) -> None:
    publisher = FakeEventPublisher()

    @asynccontextmanager
    async def open_publisher(
        settings: KafkaSettings, metrics: PublishMetrics, tracer: Tracer
    ) -> AsyncIterator[FakeEventPublisher]:
        yield publisher

    asyncio.run(
        PublishSampleCommand(KafkaSettings(), FakeMetrics(), open_publisher).run(NO_ARGUMENTS)
    )

    assert publisher.published == [SAMPLE_EVENT]
    assert capsys.readouterr().out.strip() == (
        f"published {SAMPLE_EVENT.event_id} to events.normalized"
    )


def test_sample_event_id_is_stable() -> None:
    assert SAMPLE_EVENT.event_id == UUID("f9976cac-b4f9-5486-9348-4aa78a1ffc73")


def test_publish_sample_reports_unreachable_kafka(unused_tcp_port: int) -> None:
    settings = KafkaSettings(bootstrap_servers=f"localhost:{unused_tcp_port}")
    with pytest.raises(CommandError, match=f"Kafka at localhost:{unused_tcp_port}"):
        asyncio.run(PublishSampleCommand(settings, FakeMetrics()).run(NO_ARGUMENTS))


def test_consume_reports_unreachable_clickhouse(unused_tcp_port: int) -> None:
    clickhouse = ClickHouseSettings(port=unused_tcp_port, password=SecretStr("secret"))
    with pytest.raises(CommandError, match=f"ClickHouse at localhost:{unused_tcp_port}") as error:
        asyncio.run(
            ConsumeCommand(KafkaSettings(), clickhouse, FakeMetrics(), open_no_op_tracer).run(
                NO_ARGUMENTS
            )
        )
    assert "secret" not in str(error.value)


def test_consume_reports_unreachable_kafka(unused_tcp_port: int) -> None:
    kafka = KafkaSettings(bootstrap_servers=f"localhost:{unused_tcp_port}")
    command = ConsumeCommand(
        kafka, ClickHouseSettings(), FakeMetrics(), open_no_op_tracer, open_sink=open_null_sink
    )
    with pytest.raises(CommandError, match=f"Kafka at localhost:{unused_tcp_port}"):
        asyncio.run(command.run(NO_ARGUMENTS))


@asynccontextmanager
async def open_null_attributor(
    settings: ClickHouseSettings, engine: AttributionEngine
) -> AsyncIterator[NullSink]:
    yield NullSink()


def test_attribute_reports_an_invalid_custom_catalog_in_one_line(tmp_path: Path) -> None:
    path = tmp_path / "custom.yaml"
    path.write_text("agents: []", encoding="utf-8")
    attribution = AttributionSettings(custom_catalog=path)
    command = AttributeCommand(
        KafkaSettings(), ClickHouseSettings(), attribution, FakeMetrics(), open_no_op_tracer
    )
    with pytest.raises(CommandError, match=f"invalid signatures catalog {path}"):
        asyncio.run(command.run(NO_ARGUMENTS))


def test_attribute_reports_unreachable_clickhouse(unused_tcp_port: int) -> None:
    clickhouse = ClickHouseSettings(port=unused_tcp_port, password=SecretStr("secret"))
    command = AttributeCommand(
        KafkaSettings(), clickhouse, AttributionSettings(), FakeMetrics(), open_no_op_tracer
    )
    with pytest.raises(CommandError, match=f"ClickHouse at localhost:{unused_tcp_port}") as error:
        asyncio.run(command.run(NO_ARGUMENTS))
    assert "secret" not in str(error.value)


def test_attribute_reports_unreachable_kafka(unused_tcp_port: int) -> None:
    kafka = KafkaSettings(bootstrap_servers=f"localhost:{unused_tcp_port}")
    command = AttributeCommand(
        kafka,
        ClickHouseSettings(),
        AttributionSettings(),
        FakeMetrics(),
        open_no_op_tracer,
        open_attributor=open_null_attributor,
    )
    with pytest.raises(CommandError, match=f"Kafka at localhost:{unused_tcp_port}"):
        asyncio.run(command.run(NO_ARGUMENTS))


class RecordingPostgresMigration:
    def __init__(self, outcome: str | Exception) -> None:
        self.outcome = outcome
        self.migrated: list[PostgresSettings] = []

    async def __call__(self, settings: PostgresSettings) -> str | None:
        self.migrated.append(settings)
        if isinstance(self.outcome, Exception):
            raise self.outcome
        return self.outcome


@pytest.mark.integration
def test_migrate_runs_postgres_after_clickhouse_and_reports_its_revision(
    clickhouse_settings: ClickHouseSettings, capsys: pytest.CaptureFixture[str]
) -> None:
    postgres = PostgresSettings(host="pg")
    migration = RecordingPostgresMigration("0001")
    asyncio.run(
        MigrateCommand(
            clickhouse_settings, ReworkSettings(), RetentionSettings(), postgres, migration
        ).run(NO_ARGUMENTS)
    )
    assert migration.migrated == [postgres]
    kept, summary = capsys.readouterr().out.splitlines()
    assert kept == "events kept forever"
    assert summary.endswith("; PostgreSQL at revision 0001")


@pytest.mark.integration
def test_a_postgres_failure_in_migrate_names_postgres(
    clickhouse_settings: ClickHouseSettings,
) -> None:
    migration = RecordingPostgresMigration(OSError("Connect call failed"))
    command = MigrateCommand(
        clickhouse_settings,
        ReworkSettings(),
        RetentionSettings(),
        PostgresSettings(port=6543),
        migration,
    )
    with pytest.raises(CommandError, match=r"^PostgreSQL at localhost:6543: Connect call failed$"):
        asyncio.run(command.run(NO_ARGUMENTS))


def test_a_clickhouse_failure_in_migrate_skips_postgres(unused_tcp_port: int) -> None:
    migration = RecordingPostgresMigration("0001")
    command = MigrateCommand(
        ClickHouseSettings(port=unused_tcp_port),
        ReworkSettings(),
        RetentionSettings(),
        PostgresSettings(),
        migration,
    )
    with pytest.raises(CommandError, match=r"^ClickHouse at "):
        asyncio.run(command.run(NO_ARGUMENTS))
    assert migration.migrated == []
