from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

try:
    import google.cloud.logging  # type: ignore
except Exception:  # pragma: no cover
    google = None
else:  # pragma: no cover
    google = google.cloud.logging


DEFAULT_LOG_DIR = Path(os.getenv("JSON_LOG_DIR", "logs"))
DEFAULT_PIPELINE_NAME = os.getenv("PIPELINE_NAME", "us_retail_batch_pipeline")


@dataclass
class LogContext:
    pipeline: str = DEFAULT_PIPELINE_NAME
    component: str = "app"
    task: str | None = None
    run_id: str | None = None
    extra: dict[str, Any] = field(default_factory=dict)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "timestamp": _utc_now(),
            "level": record.levelname,
            "message": record.getMessage(),
        }
        if hasattr(record, "json_fields") and isinstance(record.json_fields, dict):
            payload.update(record.json_fields)
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


class CloudJsonLogger:
    def __init__(self, name: str) -> None:
        self.name = name
        self.client = None
        self.logger = None
        if os.getenv("ENABLE_GCP_CLOUD_LOGGING", "false").lower() == "true" and google is not None:
            try:  # pragma: no cover
                self.client = google.Client()
                self.logger = self.client.logger(name)
            except Exception:
                self.client = None
                self.logger = None

    def log(self, payload: dict[str, Any], severity: str = "INFO") -> None:
        if self.logger is not None:  # pragma: no cover
            self.logger.log_struct(payload, severity=severity)


class JsonLoggerAdapter(logging.LoggerAdapter):
    def process(self, msg: str, kwargs: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        extra = kwargs.setdefault("extra", {})
        json_fields = extra.setdefault("json_fields", {})
        json_fields.update(self.extra)
        return msg, kwargs



def configure_json_logger(name: str, log_dir: Path | str | None = None) -> JsonLoggerAdapter:
    preferred_log_dir = Path(log_dir or DEFAULT_LOG_DIR)

    try:
        preferred_log_dir.mkdir(parents=True, exist_ok=True)
        resolved_log_dir = preferred_log_dir
    except PermissionError:
        resolved_log_dir = Path("/tmp/airflow_pipeline_logs")
        resolved_log_dir.mkdir(parents=True, exist_ok=True)

    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)
    logger.propagate = False

    if not logger.handlers:
        stream_handler = logging.StreamHandler()
        stream_handler.setFormatter(JsonFormatter())
        logger.addHandler(stream_handler)

        file_handler = logging.FileHandler(resolved_log_dir / f"{name}.jsonl")
        file_handler.setFormatter(JsonFormatter())
        logger.addHandler(file_handler)

    return JsonLoggerAdapter(logger, {})



def emit_event(
    logger: JsonLoggerAdapter,
    *,
    event: str,
    status: str,
    context: LogContext,
    severity: str = "INFO",
    message: str | None = None,
    **fields: Any,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "event": event,
        "status": status,
        "pipeline": context.pipeline,
        "component": context.component,
        "task": context.task,
        "run_id": context.run_id,
        **context.extra,
        **fields,
    }
    payload = {k: v for k, v in payload.items() if v is not None}

    log_method = getattr(logger, severity.lower(), logger.info)
    log_method(message or event, extra={"json_fields": payload})

    cloud_logger = CloudJsonLogger(context.pipeline)
    cloud_logger.log(payload, severity=severity)
    return payload
