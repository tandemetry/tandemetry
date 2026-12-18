import io
import json
import logging
from typing import Any

from tandemetry.api.observability import AnsweredRequest
from tandemetry.observability.logs import LoggingAuditLog, configure_logging

REQUEST = AnsweredRequest(
    method="GET",
    route="/api/v1/metrics/cohorts",
    status=200,
    seconds=0.5,
    principal="reader01",
    client="10.0.0.7",
)


def json_logger() -> tuple[logging.Logger, io.StringIO]:
    logger = logging.Logger("test")
    stream = io.StringIO()
    configure_logging(logger, stream)
    return logger, stream


def lines(stream: io.StringIO) -> list[dict[str, Any]]:
    return [json.loads(line) for line in stream.getvalue().splitlines()]


def test_an_answered_request_is_one_json_line_with_its_fields() -> None:
    logger, stream = json_logger()
    LoggingAuditLog(logger).request_answered(REQUEST)
    [entry] = lines(stream)
    assert entry["time"].endswith("+00:00")
    assert {key: value for key, value in entry.items() if key != "time"} == {
        "level": "INFO",
        "logger": "test",
        "message": "request answered",
        "method": "GET",
        "route": "/api/v1/metrics/cohorts",
        "status": 200,
        "seconds": 0.5,
        "principal": "reader01",
        "client": "10.0.0.7",
        "replayed": False,
    }


def test_a_plain_record_keeps_its_message_and_error() -> None:
    logger, stream = json_logger()
    try:
        raise ValueError("boom")
    except ValueError:
        logger.exception("batch failed for %s", "raw.github")
    [entry] = lines(stream)
    assert entry["message"] == "batch failed for raw.github"
    assert "ValueError: boom" in entry["error"]


def test_records_below_info_are_dropped() -> None:
    logger, stream = json_logger()
    logger.debug("noise")
    assert stream.getvalue() == ""


def test_configuring_twice_replaces_the_handler() -> None:
    logger, stream = json_logger()
    configure_logging(logger, stream)
    logger.info("once")
    assert len(lines(stream)) == 1


def test_http_clients_log_only_warnings_so_no_request_url_is_written() -> None:
    json_logger()
    assert logging.getLogger("httpx").getEffectiveLevel() == logging.WARNING
