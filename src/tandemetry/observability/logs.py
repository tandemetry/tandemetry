import json
import logging
from dataclasses import asdict
from datetime import UTC, datetime
from typing import Any, TextIO

from tandemetry.api.observability import AnsweredRequest

AUDIT_LOGGER = "tandemetry.audit"
AUDIT_MESSAGE = "request answered"
FIELDS = "fields"
CHATTY_LOGGERS = ("httpx", "httpcore")


class JsonLogFormatter(logging.Formatter):
    """One JSON object per record: time, level, logger, message, its fields and any error."""

    def format(self, record: logging.LogRecord) -> str:
        entry: dict[str, Any] = {
            "time": datetime.fromtimestamp(record.created, UTC).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            **getattr(record, FIELDS, {}),
        }
        if record.exc_info:
            entry["error"] = self.formatException(record.exc_info)
        return json.dumps(entry, default=str)


def configure_logging(root: logging.Logger, stream: TextIO) -> None:
    """Send records at INFO and above to `stream` as JSON lines; HTTP clients only from WARNING."""
    handler = logging.StreamHandler(stream)
    handler.setFormatter(JsonLogFormatter())
    root.handlers = [handler]
    root.setLevel(logging.INFO)
    for name in CHATTY_LOGGERS:
        logging.getLogger(name).setLevel(logging.WARNING)


class LoggingAuditLog:
    """Writes each answered request as one structured record on the audit logger."""

    def __init__(self, logger: logging.Logger) -> None:
        self._logger = logger

    def request_answered(self, request: AnsweredRequest) -> None:
        self._logger.info(AUDIT_MESSAGE, extra={FIELDS: asdict(request)})
