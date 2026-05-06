"""
logger.py — Structured JSON logger with run-ID correlation
All log records include run_id, pipeline name, and ISO timestamp
for easy ingestion into Splunk, Datadog, or Azure Monitor.
"""

import json
import logging
import sys
from datetime import datetime, timezone


class JsonFormatter(logging.Formatter):
    """Emit each log record as a single-line JSON object."""

    RESERVED = {"msg", "args", "levelname", "name", "pathname", "lineno", "exc_info"}

    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "timestamp": datetime.fromtimestamp(
                record.created, tz=timezone.utc
            ).isoformat(),
            "level":     record.levelname,
            "logger":    record.name,
            "message":   record.getMessage(),
        }

        # Attach any extra kwargs passed via logger.info(msg, extra={...})
        for key, value in vars(record).items():
            if key not in logging.LogRecord.__dict__ and key not in self.RESERVED:
                payload[key] = value

        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)

        return json.dumps(payload, default=str)


class PipelineLogger:
    """
    Thin wrapper around stdlib logging that:
    - emits structured JSON to stdout (captured by Databricks driver logs)
    - injects run_id and pipeline_name into every record
    - exposes .info / .warning / .error / .debug methods
    """

    def __init__(self, run_id: str, pipeline_name: str, level: int = logging.INFO):
        self.run_id = run_id
        self.pipeline_name = pipeline_name

        self._log = logging.getLogger(f"etl.{pipeline_name}")
        self._log.setLevel(level)

        if not self._log.handlers:
            handler = logging.StreamHandler(sys.stdout)
            handler.setFormatter(JsonFormatter())
            self._log.addHandler(handler)
            self._log.propagate = False

    # ── Public interface ──────────────────────────────────────────────────────

    def debug(self, msg: str, **kwargs) -> None:
        self._emit(logging.DEBUG, msg, **kwargs)

    def info(self, msg: str, **kwargs) -> None:
        self._emit(logging.INFO, msg, **kwargs)

    def warning(self, msg: str, **kwargs) -> None:
        self._emit(logging.WARNING, msg, **kwargs)

    def error(self, msg: str, exc_info: bool = False, **kwargs) -> None:
        self._emit(logging.ERROR, msg, exc_info=exc_info, **kwargs)

    def critical(self, msg: str, **kwargs) -> None:
        self._emit(logging.CRITICAL, msg, **kwargs)

    # ── Internal ──────────────────────────────────────────────────────────────

    def _emit(self, level: int, msg: str, exc_info: bool = False, extra: dict = None, **kwargs) -> None:
        merged = {"run_id": self.run_id, "pipeline": self.pipeline_name}
        if extra:
            merged.update(extra)
        merged.update(kwargs)
        self._log.log(level, msg, extra=merged, exc_info=exc_info)


# ── Convenience factory ───────────────────────────────────────────────────────

def get_logger(run_id: str, pipeline_name: str) -> PipelineLogger:
    return PipelineLogger(run_id=run_id, pipeline_name=pipeline_name)
