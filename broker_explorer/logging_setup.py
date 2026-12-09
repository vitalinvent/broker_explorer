from __future__ import annotations
import logging, re, sys, threading
from pathlib import Path

_SECRET_PATTERNS = [
    (re.compile(r'(?i)(password|passwd|token|secret|api[_-]?key|authorization)(\s*[=:]\s*)([^\s,;]+)'), r'\1\2[REDACTED]'),
    (re.compile(r'(?i)(://[^:/\s]+:)[^@/\s]+(@)'), r'\1[REDACTED]\2'),
    (re.compile(r'(?i)(sasl\.jaas\.config\s*[=:]\s*)([^\n]+)'), r'\1[REDACTED]'),
]

def safe(value) -> str:
    text = str(value)
    for pattern, replacement in _SECRET_PATTERNS:
        text = pattern.sub(replacement, text)
    return text

class RedactingFormatter(logging.Formatter):
    def format(self, record):
        if record.msg:
            record.msg = safe(record.msg)
        if record.args:
            record.args = tuple(safe(v) for v in record.args) if isinstance(record.args, tuple) else safe(record.args)
        return safe(super().format(record))

def configure_logging(root: Path):
    log_dir = root / 'logs'
    log_dir.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger('broker_explorer')
    logger.setLevel(logging.DEBUG)
    logger.handlers.clear()
    handler = logging.FileHandler(log_dir / 'broker_explorer.log', encoding='utf-8')
    handler.setLevel(logging.DEBUG)
    handler.setFormatter(RedactingFormatter('%(asctime)s.%(msecs)03d %(levelname)s [%(threadName)s] %(name)s: %(message)s', datefmt='%Y-%m-%d %H:%M:%S'))
    logger.addHandler(handler)
    logger.propagate = False
    def excepthook(exc_type, exc, tb):
        logger.critical('UNHANDLED APPLICATION EXCEPTION', exc_info=(exc_type, exc, tb))
        sys.__excepthook__(exc_type, exc, tb)
    sys.excepthook = excepthook
    if hasattr(threading, 'excepthook'):
        def thread_hook(args):
            logger.critical('UNHANDLED THREAD EXCEPTION in %s', args.thread.name, exc_info=(args.exc_type, args.exc_value, args.exc_traceback))
        threading.excepthook = thread_hook
    logger.info('=== Broker Explorer session started ===')
    logger.info('Log file: %s', log_dir / 'broker_explorer.log')
    return logger
