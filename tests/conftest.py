import asyncio
import socket
import uuid
from collections.abc import Iterator
from pathlib import Path

import pytest
from pydantic import SecretStr
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import (
    ExecWaitStrategy,
    HttpWaitStrategy,
    LogMessageWaitStrategy,
)

from tandemetry.events.envelope import Event
from tandemetry.events.sample import SAMPLE_EVENT
from tandemetry.settings import ClickHouseSettings, KafkaSettings, PostgresSettings
from tandemetry.storage.clickhouse import clickhouse_client
from tandemetry.storage.postgres import postgres_engine

CLICKHOUSE_IMAGE = "clickhouse/clickhouse-server:25.8.33"
CLICKHOUSE_HTTP_PORT = 8123
CLICKHOUSE_GRAFANA_USER = "grafana"
CLICKHOUSE_GRAFANA_PASSWORD = SecretStr("grafana-test")
DEPLOY = Path(__file__).parents[1] / "deploy"
CLICKHOUSE_USERS_D = DEPLOY / "clickhouse" / "users.d"
CLICKHOUSE_WORKLOADS = ("migrate", "consume", "attribute", "serve")
POSTGRES_WORKLOADS = ("migrate", "serve")
POSTGRES_ROLES = DEPLOY / "postgres" / "roles.sql"
KAFKA_IMAGE = "apache/kafka:4.4.0"
POSTGRES_IMAGE = "postgres:17.11"
POSTGRES_PORT = 5432
KAFKA_HOST_LISTENER_PORT = 29092
EVENTS_TOPIC_PARTITIONS = 3


@pytest.fixture
def event() -> Event:
    return SAMPLE_EVENT


def workload_password(workload: str) -> str:
    return f"{workload}-test"


def as_workload[StoreSettings: (ClickHouseSettings, PostgresSettings)](
    server: StoreSettings, workload: str
) -> StoreSettings:
    """The server's settings with the credentials of the user the `workload` connects as."""
    return server.model_copy(
        update={
            "username": f"tandemetry_{workload}",
            "password": SecretStr(workload_password(workload)),
        }
    )


@pytest.fixture(scope="session")
def clickhouse_server() -> Iterator[ClickHouseSettings]:
    settings = ClickHouseSettings(username="tandemetry", password=SecretStr("test"))
    container = (
        DockerContainer(CLICKHOUSE_IMAGE)
        .with_exposed_ports(CLICKHOUSE_HTTP_PORT)
        .with_envs(
            CLICKHOUSE_USER=settings.username,
            CLICKHOUSE_PASSWORD=settings.password.get_secret_value(),
            CLICKHOUSE_DB=settings.database,
            CLICKHOUSE_GRAFANA_PASSWORD=CLICKHOUSE_GRAFANA_PASSWORD.get_secret_value(),
            **{
                f"CLICKHOUSE_{workload.upper()}_PASSWORD": workload_password(workload)
                for workload in CLICKHOUSE_WORKLOADS
            },
        )
        .with_volume_mapping(
            str(CLICKHOUSE_USERS_D / "grafana.xml"),
            "/etc/clickhouse-server/users.d/grafana.xml",
            "ro",
        )
        .with_volume_mapping(
            str(CLICKHOUSE_USERS_D / "tandemetry.xml"),
            "/etc/clickhouse-server/users.d/tandemetry.xml",
            "ro",
        )
        .waiting_for(HttpWaitStrategy(CLICKHOUSE_HTTP_PORT, "/ping"))
    )
    with container:
        yield settings.model_copy(
            update={
                "host": container.get_container_host_ip(),
                "port": container.get_exposed_port(CLICKHOUSE_HTTP_PORT),
            }
        )


@pytest.fixture
def clickhouse_grafana_settings(clickhouse_server: ClickHouseSettings) -> ClickHouseSettings:
    return clickhouse_server.model_copy(
        update={
            "username": CLICKHOUSE_GRAFANA_USER,
            "password": CLICKHOUSE_GRAFANA_PASSWORD,
        }
    )


async def create_database(server: ClickHouseSettings, database: str) -> None:
    async with clickhouse_client(server) as client:
        await client.command(f"CREATE DATABASE {database}")


@pytest.fixture
def clickhouse_settings(clickhouse_server: ClickHouseSettings) -> ClickHouseSettings:
    database = f"test_{uuid.uuid4().hex}"
    asyncio.run(create_database(clickhouse_server, database))
    return clickhouse_server.model_copy(update={"database": database})


def free_host_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port: int = probe.getsockname()[1]
        return port


@pytest.fixture
def unused_tcp_port() -> int:
    return free_host_port()


@pytest.fixture(scope="session")
def kafka_broker() -> Iterator[tuple[DockerContainer, str]]:
    host_port = free_host_port()
    container = (
        DockerContainer(KAFKA_IMAGE)
        .with_bind_ports(KAFKA_HOST_LISTENER_PORT, host_port)
        .with_envs(
            KAFKA_NODE_ID="1",
            KAFKA_PROCESS_ROLES="broker,controller",
            KAFKA_LISTENERS=f"PLAINTEXT://:9092,CONTROLLER://:9093,HOST://:{KAFKA_HOST_LISTENER_PORT}",
            KAFKA_ADVERTISED_LISTENERS=f"PLAINTEXT://localhost:9092,HOST://localhost:{host_port}",
            KAFKA_LISTENER_SECURITY_PROTOCOL_MAP="CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,HOST:PLAINTEXT",
            KAFKA_CONTROLLER_LISTENER_NAMES="CONTROLLER",
            KAFKA_CONTROLLER_QUORUM_VOTERS="1@localhost:9093",
            KAFKA_INTER_BROKER_LISTENER_NAME="PLAINTEXT",
            KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR="1",
            KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR="1",
            KAFKA_TRANSACTION_STATE_LOG_MIN_ISR="1",
            KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS="0",
        )
        .waiting_for(LogMessageWaitStrategy("Kafka Server started"))
    )
    with container:
        yield container, f"localhost:{host_port}"


@pytest.fixture
def kafka_settings(kafka_broker: tuple[DockerContainer, str]) -> KafkaSettings:
    container, bootstrap_servers = kafka_broker
    topic = f"events-{uuid.uuid4().hex}"
    created = container.exec(
        [
            "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server",
            "localhost:9092",
            "--create",
            "--topic",
            topic,
            "--partitions",
            str(EVENTS_TOPIC_PARTITIONS),
        ]
    )
    assert created.exit_code == 0, created.output
    return KafkaSettings(
        bootstrap_servers=bootstrap_servers,
        events_topic=topic,
        consumer_group=f"group-{uuid.uuid4().hex}",
    )


@pytest.fixture(scope="session")
def postgres_container() -> Iterator[tuple[DockerContainer, PostgresSettings]]:
    settings = PostgresSettings(password=SecretStr("test"))
    container = (
        DockerContainer(POSTGRES_IMAGE)
        .with_exposed_ports(POSTGRES_PORT)
        .with_envs(
            POSTGRES_USER=settings.username,
            POSTGRES_PASSWORD=settings.password.get_secret_value(),
            POSTGRES_DB=settings.database,
        )
        .with_volume_mapping(str(POSTGRES_ROLES), "/roles/roles.sql", "ro")
        .waiting_for(ExecWaitStrategy(["pg_isready", "-h", "127.0.0.1", "-U", settings.username]))
    )
    with container:
        yield (
            container,
            settings.model_copy(
                update={
                    "host": container.get_container_host_ip(),
                    "port": container.get_exposed_port(POSTGRES_PORT),
                }
            ),
        )


@pytest.fixture(scope="session")
def postgres_server(
    postgres_container: tuple[DockerContainer, PostgresSettings],
) -> PostgresSettings:
    return postgres_container[1]


async def create_postgres_database(server: PostgresSettings, database: str) -> None:
    async with postgres_engine(server) as engine, engine.connect() as connection:
        await connection.execution_options(isolation_level="AUTOCOMMIT")
        await connection.exec_driver_sql(f"CREATE DATABASE {database}")


@pytest.fixture
def postgres_settings(postgres_server: PostgresSettings) -> PostgresSettings:
    database = f"test_{uuid.uuid4().hex}"
    asyncio.run(create_postgres_database(postgres_server, database))
    return postgres_server.model_copy(update={"database": database})
