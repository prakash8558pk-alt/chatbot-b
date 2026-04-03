import json
import logging
import os
import sys
from typing import Any


DEFAULT_LOG_LEVEL = (os.getenv("LOG_LEVEL") or "INFO").strip().upper()


class _MaxLevelFilter(logging.Filter):
    def __init__(self, max_level: int) -> None:
        super().__init__()
        self._max_level = max_level

    def filter(self, record: logging.LogRecord) -> bool:
        return int(record.levelno) <= self._max_level


def _redact_value(value: Any) -> Any:
    sensitive_markers = (
        "password",
        "secret",
        "token",
        "authorization",
        "cookie",
        "api_key",
        "auth",
        "jwt",
        "key",
    )
    if isinstance(value, dict):
        sanitized: dict[str, Any] = {}
        for key, item in value.items():
            lowered = str(key or "").strip().lower()
            if any(marker in lowered for marker in sensitive_markers):
                sanitized[str(key)] = "***"
            else:
                sanitized[str(key)] = _redact_value(item)
        return sanitized
    if isinstance(value, (list, tuple, set)):
        return [_redact_value(item) for item in value]
    if isinstance(value, str):
        text = value.strip()
        if len(text) > 1200:
            text = f"{text[:1200]}..."
        return text
    return value


def _serialize_context(context: dict[str, Any]) -> str:
    if not context:
        return ""
    try:
        payload = json.dumps(_redact_value(context), ensure_ascii=True, default=str, sort_keys=True)
    except Exception:
        payload = json.dumps({"context_error": "failed_to_serialize"}, ensure_ascii=True)
    return payload


def setup_backend_logging() -> None:
    root_logger = logging.getLogger()
    if bool(getattr(root_logger, "_trainingai_logging_ready", False)):
        return

    for handler in list(root_logger.handlers):
        root_logger.removeHandler(handler)

    formatter = logging.Formatter(
        fmt="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    stdout_handler = logging.StreamHandler(sys.stdout)
    stdout_handler.setLevel(logging.DEBUG)
    stdout_handler.addFilter(_MaxLevelFilter(logging.WARNING))
    stdout_handler.setFormatter(formatter)

    stderr_handler = logging.StreamHandler(sys.stderr)
    stderr_handler.setLevel(logging.ERROR)
    stderr_handler.setFormatter(formatter)

    root_logger.addHandler(stdout_handler)
    root_logger.addHandler(stderr_handler)
    root_logger.setLevel(getattr(logging, DEFAULT_LOG_LEVEL, logging.INFO))
    logging.captureWarnings(True)
    root_logger._trainingai_logging_ready = True


def get_logger(name: str) -> logging.Logger:
    setup_backend_logging()
    return logging.getLogger(name)


def log_event(logger: logging.Logger, level: int, event: str, **context: Any) -> None:
    serialized = _serialize_context(context)
    if serialized:
        logger.log(level, "%s | %s", event, serialized)
        return
    logger.log(level, event)


def log_exception(logger: logging.Logger, event: str, exc: BaseException | None = None, **context: Any) -> None:
    serialized = _serialize_context(context)
    if serialized:
        logger.exception("%s | %s", event, serialized, exc_info=exc or True)
        return
    logger.exception(event, exc_info=exc or True)
