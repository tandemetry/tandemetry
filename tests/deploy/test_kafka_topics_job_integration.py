import uuid

import pytest

from tests.conftest import (
    KAFKA_SCRAM_PASSWORD,
    KAFKA_SCRAM_USER,
    TLS_MOUNT,
    KafkaBroker,
)
from tests.deploy.helm_tools import rendered

pytestmark = pytest.mark.integration

WITH_KAFKA_CA = (
    "--set",
    "kafka.caSecret=kafka-ca",
    "--show-only",
    "templates/kafka-topics-job.yaml",
)


def run_job(broker: KafkaBroker, password: str) -> tuple[int, str, list[str]]:
    """Run the rendered kafka-topics script in the broker image against its SASL_SSL listener."""
    (job,) = rendered(*WITH_KAFKA_CA)
    (container,) = job["spec"]["template"]["spec"]["containers"]
    env = {variable["name"]: variable.get("value") for variable in container["env"]}
    assert env["CA_FILE"].endswith("/ca.crt")
    topics = [f"job-{uuid.uuid4().hex}" for _ in range(4)]
    env |= {
        "BOOTSTRAP_SERVERS": broker.secure_bootstrap_servers,
        "KAFKA_USERNAME": KAFKA_SCRAM_USER,
        "KAFKA_PASSWORD": password,
        "CA_FILE": f"{TLS_MOUNT}/ca.crt",
        "RAW_TOPIC": topics[0],
        "NORMALIZED_TOPIC": topics[1],
        "RAW_DEAD_LETTER_TOPIC": topics[2],
        "NORMALIZED_DEAD_LETTER_TOPIC": topics[3],
    }
    exit_code, output = broker.container.get_wrapped_container().exec_run(
        [*container["command"], *container["args"]], environment=env
    )
    return exit_code, output.decode(), topics


def test_the_topics_job_creates_the_topics_over_sasl_ssl(kafka_broker: KafkaBroker) -> None:
    exit_code, output, topics = run_job(kafka_broker, KAFKA_SCRAM_PASSWORD.get_secret_value())
    assert exit_code == 0, output
    assert set(topics) <= set(output.split())
    for dead_letters in topics[2:]:
        described = kafka_broker.container.exec(
            [
                "/opt/kafka/bin/kafka-configs.sh",
                *("--bootstrap-server", "localhost:9092", "--describe"),
                *("--entity-type", "topics", "--entity-name", dead_letters),
            ]
        ).output.decode()
        assert "max.message.bytes=33619968" in described
        assert "retention.ms=2592000000" in described


def test_the_topics_job_fails_on_a_wrong_password(kafka_broker: KafkaBroker) -> None:
    exit_code, output, _ = run_job(kafka_broker, "wrong")
    assert exit_code != 0
    assert "Authentication failed" in output


@pytest.mark.parametrize("password", ['pa"ss', "pa\\ss", "pass\n", "pass\r"])
def test_the_topics_job_refuses_a_password_it_cannot_quote(
    kafka_broker: KafkaBroker, password: str
) -> None:
    exit_code, output, _ = run_job(kafka_broker, password)
    assert exit_code != 0
    assert "must not contain a quote, backslash or line break" in output
