import json
import logging
import os
import sys
from contextvars import ContextVar
from datetime import UTC, datetime
from logging.handlers import WatchedFileHandler
from typing import Any

# Set per request (API) or per job and supervisor task, and added to every record logged under them.
request_id: ContextVar[str | None] = ContextVar("request_id", default=None)
run_id: ContextVar[str | None] = ContextVar("run_id", default=None)
user_id: ContextVar[str | None] = ContextVar("user_id", default=None)

# uvicorn also attaches a copy of its message with terminal colour codes.
_STANDARD = set(logging.makeLogRecord({}).__dict__) | {"message", "asctime", "taskName", "color_message"}


def _fields(record: logging.LogRecord, static: dict[str, str], formatter: logging.Formatter) -> dict[str, Any]:
    fields: dict[str, Any] = {
        "time": datetime.fromtimestamp(record.created, UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "level": record.levelname.lower(),
        **static,
        "logger": record.name,
        "msg": record.getMessage(),
    }
    for name, var in (("request_id", request_id), ("user_id", user_id), ("run_id", run_id)):
        if (value := var.get()) is not None:
            fields[name] = value
    fields.update((key, value) for key, value in record.__dict__.items() if key not in _STANDARD and value is not None)
    if record.exc_info:
        fields["error"] = formatter.formatException(record.exc_info)
    return fields


def _logfmt_value(value: Any, quoted: bool = False) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    text = value if isinstance(value, str) else json.dumps(value, default=str) if isinstance(value, (dict, list, tuple)) else str(value)
    if not quoted and text and not any(c in text for c in ' ="\\\n\t'):
        return text
    return '"' + text.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n").replace("\t", "\\t") + '"'


class LogfmtFormatter(logging.Formatter):
    def __init__(self, static: dict[str, str]) -> None:
        super().__init__()
        self.static = static

    def format(self, record: logging.LogRecord) -> str:
        return " ".join(f"{key}={_logfmt_value(value, key == 'msg')}" for key, value in _fields(record, self.static, self).items())


def setup_logging(service: str, **static: str) -> None:
    formatter = LogfmtFormatter({"service": service, **static})
    path = os.environ.get("ARCHIPELAGO_LOG_FILE", f"logs/{service}.log")
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    handlers: list[logging.Handler] = [logging.StreamHandler(sys.stdout), WatchedFileHandler(path, encoding="utf-8")]
    for handler in handlers:
        handler.setFormatter(formatter)
    logging.basicConfig(level=os.environ.get("ARCHIPELAGO_LOG_LEVEL", "info").upper(), handlers=handlers, force=True)
    # httpx logs every runner call and uvicorn.access every request, which the API's middleware already logs.
    for name in ("httpx", "httpcore", "uvicorn.access"):
        logging.getLogger(name).setLevel(logging.WARNING)
    # uvicorn sets up its own handlers before importing the app; send its records through ours instead.
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        logging.getLogger(name).handlers.clear()
        logging.getLogger(name).propagate = True
