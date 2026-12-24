import asyncio
import socket
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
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
from tandemetry.settings import (
    ClickHouseSettings,
    KafkaSettings,
    PostgresSettings,
    RedisSettings,
)
from tandemetry.storage.clickhouse import clickhouse_client
from tandemetry.storage.postgres import postgres_engine
from tests.tls_certificates import TlsFiles, issue_tls_files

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
TLS_MOUNT = "/tls"
CLICKHOUSE_HTTPS_PORT = 8443
CLICKHOUSE_TLS_CONFIG = f"""<clickhouse>
    <https_port>{CLICKHOUSE_HTTPS_PORT}</https_port>
    <openSSL>
        <server>
            <certificateFile>{TLS_MOUNT}/server.crt</certificateFile>
            <privateKeyFile>{TLS_MOUNT}/server.key</privateKeyFile>
            <verificationMode>none</verificationMode>
        </server>
    </openSSL>
</clickhouse>
"""
POSTGRES_TLS_DIR = "/var/run/postgresql"
POSTGRES_WITH_TLS = (
    f"install -o postgres -g postgres -m 600 {TLS_MOUNT}/server.key {TLS_MOUNT}/server.crt "
    f"{POSTGRES_TLS_DIR}/ && exec docker-entrypoint.sh postgres -c ssl=on "
    f"-c ssl_cert_file={POSTGRES_TLS_DIR}/server.crt -c ssl_key_file={POSTGRES_TLS_DIR}/server.key"
)
REDIS_IMAGE = "redis:8.12.2"
VALKEY_IMAGE = "valkey/valkey:9.2.2"
REDIS_PORT = 6379
REDIS_TLS_PORT = 6380
REDIS_START = DEPLOY / "redis" / "start.sh"
REDIS_ADMIN_PASSWORD = SecretStr("admin-test")
KAFKA_SCRAM_USER = "tandemetry"
KAFKA_SCRAM_PASSWORD = SecretStr("scram-test")
KAFKA_SCRAM_MECHANISM = "SCRAM-SHA-512"
SCRAM_LOGIN = "org.apache.kafka.common.security.scram.ScramLoginModule required;"


@pytest.fixture(scope="session")
def tls_files(tmp_path_factory: pytest.TempPathFactory) -> TlsFiles:
    files = issue_tls_files(tmp_path_factory.mktemp("tls"))
    (files.ca.parent / "clickhouse.xml").write_text(CLICKHOUSE_TLS_CONFIG)
    return files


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
def clickhouse_container(
    tls_files: TlsFiles,
) -> Iterator[tuple[DockerContainer, ClickHouseSettings]]:
    settings = ClickHouseSettings(username="tandemetry", password=SecretStr("test"))
    container = (
        DockerContainer(CLICKHOUSE_IMAGE)
        .with_exposed_ports(CLICKHOUSE_HTTP_PORT, CLICKHOUSE_HTTPS_PORT)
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
        .with_volume_mapping(str(tls_files.ca.parent), TLS_MOUNT, "ro")
        .with_volume_mapping(
            str(tls_files.ca.parent / "clickhouse.xml"),
            "/etc/clickhouse-server/config.d/tls.xml",
            "ro",
        )
        .waiting_for(HttpWaitStrategy(CLICKHOUSE_HTTP_PORT, "/ping"))
    )
    with container:
        yield (
            container,
            settings.model_copy(
                update={
                    "host": container.get_container_host_ip(),
                    "port": container.get_exposed_port(CLICKHOUSE_HTTP_PORT),
                }
            ),
        )


@pytest.fixture(scope="session")
def clickhouse_server(
    clickhouse_container: tuple[DockerContainer, ClickHouseSettings],
) -> ClickHouseSettings:
    return clickhouse_container[1]


@pytest.fixture
def clickhouse_tls_settings(
    clickhouse_container: tuple[DockerContainer, ClickHouseSettings], tls_files: TlsFiles
) -> ClickHouseSettings:
    container, settings = clickhouse_container
    return settings.model_copy(
        update={
            "port": container.get_exposed_port(CLICKHOUSE_HTTPS_PORT),
            "secure": True,
            "ca_file": tls_files.ca,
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


@dataclass(frozen=True)
class KafkaBroker:
    container: DockerContainer
    bootstrap_servers: str
    secure_bootstrap_servers: str


@pytest.fixture(scope="session")
def kafka_broker(tls_files: TlsFiles) -> Iterator[KafkaBroker]:
    host_port = free_host_port()
    secure_port = free_host_port()
    container = (
        DockerContainer(KAFKA_IMAGE)
        .with_bind_ports(KAFKA_HOST_LISTENER_PORT, host_port)
        .with_bind_ports(secure_port, secure_port)
        .with_volume_mapping(str(tls_files.ca.parent), TLS_MOUNT, "ro")
        .with_envs(
            KAFKA_NODE_ID="1",
            KAFKA_PROCESS_ROLES="broker,controller",
            KAFKA_LISTENERS=(
                "PLAINTEXT://:9092,CONTROLLER://:9093,"
                f"HOST://:{KAFKA_HOST_LISTENER_PORT},SECURE://:{secure_port}"
            ),
            KAFKA_ADVERTISED_LISTENERS=(
                f"PLAINTEXT://localhost:9092,HOST://localhost:{host_port},"
                f"SECURE://localhost:{secure_port}"
            ),
            KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=(
                "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,HOST:PLAINTEXT,SECURE:SASL_SSL"
            ),
            KAFKA_CONTROLLER_LISTENER_NAMES="CONTROLLER",
            KAFKA_CONTROLLER_QUORUM_VOTERS="1@localhost:9093",
            KAFKA_INTER_BROKER_LISTENER_NAME="PLAINTEXT",
            KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR="1",
            KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR="1",
            KAFKA_TRANSACTION_STATE_LOG_MIN_ISR="1",
            KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS="0",
            KAFKA_SASL_ENABLED_MECHANISMS=KAFKA_SCRAM_MECHANISM,
            KAFKA_LISTENER_NAME_SECURE_SCRAM___SHA___512_SASL_JAAS_CONFIG=SCRAM_LOGIN,
            KAFKA_LISTENER_NAME_SECURE_SSL_KEYSTORE_TYPE="PEM",
            KAFKA_LISTENER_NAME_SECURE_SSL_KEYSTORE_LOCATION=f"{TLS_MOUNT}/{tls_files.keystore.name}",
        )
        .waiting_for(LogMessageWaitStrategy("Kafka Server started"))
    )
    with container:
        scram = container.exec(
            [
                "/opt/kafka/bin/kafka-configs.sh",
                "--bootstrap-server",
                "localhost:9092",
                "--alter",
                "--entity-type",
                "users",
                "--entity-name",
                KAFKA_SCRAM_USER,
                "--add-config",
                f"{KAFKA_SCRAM_MECHANISM}=[password={KAFKA_SCRAM_PASSWORD.get_secret_value()}]",
            ]
        )
        assert scram.exit_code == 0, scram.output
        yield KafkaBroker(container, f"localhost:{host_port}", f"localhost:{secure_port}")


@pytest.fixture
def kafka_settings(kafka_broker: KafkaBroker) -> KafkaSettings:
    container = kafka_broker.container
    bootstrap_servers = kafka_broker.bootstrap_servers
    topic = f"events-{uuid.uuid4().hex}"
    dead_letter_topic = f"{topic}.dlq"
    for name, partitions in ((topic, EVENTS_TOPIC_PARTITIONS), (dead_letter_topic, 1)):
        created = container.exec(
            [
                "/opt/kafka/bin/kafka-topics.sh",
                "--bootstrap-server",
                "localhost:9092",
                "--create",
                "--topic",
                name,
                "--partitions",
                str(partitions),
            ]
        )
        assert created.exit_code == 0, created.output
    return KafkaSettings(
        bootstrap_servers=bootstrap_servers,
        events_topic=topic,
        events_dead_letter_topic=dead_letter_topic,
        consumer_group=f"group-{uuid.uuid4().hex}",
    )


@pytest.fixture
def kafka_tls_settings(
    kafka_settings: KafkaSettings, kafka_broker: KafkaBroker, tls_files: TlsFiles
) -> KafkaSettings:
    return kafka_settings.model_copy(
        update={
            "bootstrap_servers": kafka_broker.secure_bootstrap_servers,
            "security_protocol": "SASL_SSL",
            "sasl_mechanism": KAFKA_SCRAM_MECHANISM,
            "sasl_username": KAFKA_SCRAM_USER,
            "sasl_password": KAFKA_SCRAM_PASSWORD,
            "ca_file": tls_files.ca,
        }
    )


@pytest.fixture(scope="session")
def postgres_container(tls_files: TlsFiles) -> Iterator[tuple[DockerContainer, PostgresSettings]]:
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
        .with_volume_mapping(str(tls_files.ca.parent), TLS_MOUNT, "ro")
        .with_kwargs(entrypoint=["bash", "-c", POSTGRES_WITH_TLS])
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


@dataclass(frozen=True)
class RedisServer:
    container: DockerContainer
    serve: RedisSettings
    tls: RedisSettings

    @property
    def admin(self) -> RedisSettings:
        return self.serve.model_copy(update={"username": "", "password": REDIS_ADMIN_PASSWORD})


@pytest.fixture(scope="session", params=[REDIS_IMAGE, VALKEY_IMAGE])
def redis_server(request: pytest.FixtureRequest, tls_files: TlsFiles) -> Iterator[RedisServer]:
    container = (
        DockerContainer(request.param)
        .with_exposed_ports(REDIS_PORT, REDIS_TLS_PORT)
        .with_envs(
            REDIS_ADMIN_PASSWORD=REDIS_ADMIN_PASSWORD.get_secret_value(),
            REDIS_SERVE_PASSWORD=workload_password("serve"),
        )
        .with_volume_mapping(str(REDIS_START), "/redis/start.sh", "ro")
        .with_volume_mapping(str(tls_files.ca.parent), TLS_MOUNT, "ro")
        .with_command(
            [
                "sh",
                "/redis/start.sh",
                *("--tls-port", str(REDIS_TLS_PORT), "--tls-auth-clients", "no"),
                *("--tls-cert-file", f"{TLS_MOUNT}/server.crt"),
                *("--tls-key-file", f"{TLS_MOUNT}/server.key"),
                *("--tls-ca-cert-file", f"{TLS_MOUNT}/ca.crt"),
            ]
        )
        .waiting_for(LogMessageWaitStrategy("Ready to accept connections tls"))
    )
    with container:
        serve = RedisSettings(
            host=container.get_container_host_ip(),
            port=container.get_exposed_port(REDIS_PORT),
            username="tandemetry_serve",
            password=SecretStr(workload_password("serve")),
        )
        tls = serve.model_copy(
            update={
                "port": container.get_exposed_port(REDIS_TLS_PORT),
                "secure": True,
                "ca_file": tls_files.ca,
            }
        )
        yield RedisServer(container, serve, tls)
