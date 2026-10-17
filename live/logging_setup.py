"""Structured, redacted stdout logging; journal owns rotation and retention."""
from __future__ import annotations
import contextvars
import json
import logging
import logging.handlers
import os
import queue
import re
from pathlib import Path
import uuid
from datetime import datetime, timezone
from typing import Any

exchange_context = contextvars.ContextVar('exchange', default='COMMON')
job_context = contextvars.ContextVar('job_id', default=None)
BOOT_ID = uuid.uuid4().hex[:12]
_SECRETS: tuple[str, ...] = ()


def redact(text: str) -> str:
    for secret in _SECRETS:
        text = text.replace(secret, '[REDACTED]')
    return re.sub(r'(?i)((?:api[_-]?key|api[_-]?secret|secret|passphrase|authorization|signature|OK-ACCESS-SIGN|SIGN)\s*[=:]\s*)([^\s,}\"\']+)',
                  r'\1[REDACTED]', text)


def event(name: str, level: int = logging.INFO, **fields: Any) -> None:
    logging.getLogger('live.events').log(level, name, extra={'event': name, 'fields': fields})


class ContextFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        record.exchange = exchange_context.get()
        record.job_id = job_context.get()
        return True


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        obj = {'timestamp': datetime.fromtimestamp(record.created, timezone.utc).isoformat(timespec='milliseconds'),
               'level': record.levelname, 'event': getattr(record, 'event', record.name),
               'exchange': getattr(record, 'exchange', 'COMMON'),
               'job_id': getattr(record, 'job_id', None), 'boot_id': BOOT_ID,
               'version': os.getenv('BOT_VERSION', 'unknown'), 'message': record.getMessage()}
        obj.update(getattr(record, 'fields', {}))
        if record.exc_info:
            obj['exception'] = self.formatException(record.exc_info)
        return redact(json.dumps(obj, ensure_ascii=False, default=str))


class PreservingQueueHandler(logging.handlers.QueueHandler):
    def prepare(self, record: logging.LogRecord) -> logging.LogRecord:
        # Default QueueHandler flattens traceback into message and loses fields.
        import copy
        prepared = copy.copy(record)
        prepared.msg = record.getMessage()
        prepared.args = None
        return prepared


def configure_logging(level: str = 'INFO') -> logging.handlers.QueueListener:
    global _SECRETS
    _SECRETS = tuple(v for k, v in os.environ.items()
                     if v and len(v) >= 6 and any(t in k for t in ('API_KEY', 'API_SECRET', 'PASSPHRASE', 'API_HASH')))
    version_file = Path(__file__).resolve().parent.parent / '.bot_version'
    if version_file.exists() and not os.getenv('BOT_VERSION'):
        os.environ['BOT_VERSION'] = version_file.read_text().strip()
    sink = logging.StreamHandler()
    sink.setFormatter(JsonFormatter())
    output = PreservingQueueHandler(queue.SimpleQueue())
    output.addFilter(ContextFilter())
    root = logging.getLogger()
    root.handlers[:] = [output]
    root.setLevel(getattr(logging, level, logging.INFO))
    listener = logging.handlers.QueueListener(output.queue, sink, respect_handler_level=True)
    listener.start()
    return listener
