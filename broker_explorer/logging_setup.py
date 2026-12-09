from __future__ import annotations

import atexit
import faulthandler
import logging
import os
import re
import sys
import threading
from pathlib import Path
from typing import Any

_LOGGER_NAME = "broker_explorer"
_HANDLER: logging.Handler | None = None
_FAULTHANDLER_STREAM = None
_QT_MESSAGE_HANDLER = None
_STDERR_TEE = None

_SECRET_KEY = re.compile(
    r"(?i)(password|passwd|secret|token|api[_-]?key|authorization|"
    r"jaas|private[_-]?key|client[_-]?secret|username|user_name|credential)"
)
_SECRET_PATTERNS = [
    # key=value / key: value, including common SASL, OAuth and API credential names.
    (re.compile(r"(?i)(password|passwd|token|secret|api[_-]?key|authorization|username|sasl_plain_username|sasl_plain_password|client_secret)(\s*[=:]\s*)([^\s,;]+)"), r"\1\2[REDACTED]"),
    # JSON/Python-like quoted keys and values, including values containing spaces.
    (re.compile(r"(?i)([\"']?(?:password|passwd|token|secret|api[_-]?key|authorization|username|sasl_plain_username|sasl_plain_password|client_secret)[\"']?\s*:\s*)([\"'])(.*?)(\2)"), r"\1\2[REDACTED]\4"),
    (re.compile(r"(?i)(://[^:/\s]+:)[^@/\s]+(@)"), r"\1[REDACTED]\2"),
    (re.compile(r"(?i)(sasl\.jaas\.config\s*[=:]\s*)([^\n]+)"), r"\1[REDACTED]"),
    (re.compile(r"(?i)(Bearer\s+)[A-Za-z0-9._~+/-]+=*"), r"\1[REDACTED]"),
]


class _StderrTee:
    """Mirror stderr into the diagnostic log while preserving the original stream."""
    def __init__(self, original, logger: logging.Logger):
        import threading as _threading
        self.original = original
        self.logger = logger
        self._lock = _threading.RLock()
        self._buffer = ""

    @property
    def encoding(self):
        return getattr(self.original, "encoding", "utf-8")

    @property
    def errors(self):
        return getattr(self.original, "errors", "replace")

    def write(self, text):
        if not isinstance(text, str):
            text = str(text)
        if self.original is not None:
            try:
                self.original.write(text)
            except Exception:
                pass
        with self._lock:
            self._buffer += text
            while "\n" in self._buffer:
                line, self._buffer = self._buffer.split("\n", 1)
                if line.strip():
                    self.logger.error("stderr: %s", line.rstrip())
        return len(text)

    def flush(self):
        if self.original is not None:
            try:
                self.original.flush()
            except Exception:
                pass
        with self._lock:
            if self._buffer.strip():
                self.logger.error("stderr: %s", self._buffer.rstrip())
            self._buffer = ""

    def isatty(self):
        return bool(self.original and getattr(self.original, "isatty", lambda: False)())

    def fileno(self):
        if self.original is None:
            raise OSError("stderr has no file descriptor")
        return self.original.fileno()

    def writable(self):
        return True

    def __getattr__(self, name):
        if self.original is None:
            raise AttributeError(name)
        return getattr(self.original, name)


def safe(value: Any, *, key: str | None = None) -> Any:
    """Return a log-safe representation. Never log payload objects or secret values."""
    if key and _SECRET_KEY.search(str(key)):
        return "[REDACTED]"
    if isinstance(value, dict):
        return {str(k): safe(v, key=str(k)) for k, v in value.items()}
    if isinstance(value, tuple):
        return tuple(safe(v) for v in value)
    if isinstance(value, (list, set)):
        return [safe(v) for v in value]
    if isinstance(value, bytes):
        return f"<bytes len={len(value)}>"
    text = str(value)
    for pattern, replacement in _SECRET_PATTERNS:
        text = pattern.sub(replacement, text)
    return text


def safe_config(config: dict[str, Any]) -> dict[str, Any]:
    """Sanitize profile configuration before detailed connection diagnostics."""
    result: dict[str, Any] = {}
    for key, value in config.items():
        if _SECRET_KEY.search(str(key)):
            result[str(key)] = "[REDACTED]"
        elif str(key).lower() in {"additional_properties", "jaas_config"}:
            result[str(key)] = "[OMITTED: may contain credentials]"
        else:
            result[str(key)] = safe(value, key=str(key))
    return result


class RedactingFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        # Avoid mutating the shared LogRecord seen by other handlers.
        clone = logging.makeLogRecord(record.__dict__.copy())
        # Render the interpolation first, then redact the completed message.
        # Redacting the %-format template before interpolation would remove %s tokens.
        clone.msg = safe(clone.getMessage())
        clone.args = ()
        clone.exc_text = safe(clone.exc_text) if clone.exc_text else None
        return safe(super().format(clone))


def _install_exception_hooks(logger: logging.Logger) -> None:
    previous_sys_hook = sys.excepthook

    def excepthook(exc_type, exc, tb):
        logger.critical("UNHANDLED MAIN-THREAD EXCEPTION", exc_info=(exc_type, exc, tb))
        try:
            previous_sys_hook(exc_type, exc, tb)
        except Exception:
            logger.exception("Previous sys.excepthook failed")

    sys.excepthook = excepthook

    if hasattr(threading, "excepthook"):
        previous_thread_hook = threading.excepthook
        def thread_hook(args):
            logger.critical(
                "UNHANDLED PYTHON THREAD EXCEPTION thread=%s ident=%s",
                getattr(args.thread, "name", "unknown"), getattr(args.thread, "ident", None),
                exc_info=(args.exc_type, args.exc_value, args.exc_traceback),
            )
            try:
                previous_thread_hook(args)
            except Exception:
                logger.exception("Previous threading.excepthook failed")
        threading.excepthook = thread_hook

    if hasattr(sys, "unraisablehook"):
        previous_unraisable_hook = sys.unraisablehook
        def unraisable_hook(args):
            logger.critical(
                "UNRAISABLE EXCEPTION object=%r error=%s",
                safe(repr(args.object)), safe(args.err_msg or ""),
                exc_info=(args.exc_type, args.exc_value, args.exc_traceback),
            )
            try:
                previous_unraisable_hook(args)
            except Exception:
                logger.exception("Previous sys.unraisablehook failed")
        sys.unraisablehook = unraisable_hook

    def shutdown_diagnostics():
        try:
            active = [
                {"name": t.name, "ident": t.ident, "daemon": t.daemon, "alive": t.is_alive()}
                for t in threading.enumerate()
            ]
            logger.info("Python interpreter shutdown starting; active_threads=%s debugpy_loaded=%s",
                        active, "debugpy" in sys.modules)
            for handler in logger.handlers:
                try:
                    handler.flush()
                except Exception:
                    pass
        except Exception:
            pass

    if hasattr(threading, "_register_atexit"):
        try:
            threading._register_atexit(shutdown_diagnostics)
        except Exception:
            atexit.register(shutdown_diagnostics)
    else:
        atexit.register(shutdown_diagnostics)


def install_qt_message_handler(logger: logging.Logger | None = None) -> None:
    """Forward Qt warnings/errors to the application's file logger when Qt is loaded."""
    global _QT_MESSAGE_HANDLER
    logger = logger or logging.getLogger(_LOGGER_NAME)
    try:
        from PySide6.QtCore import qInstallMessageHandler, QtMsgType

        def qt_message_handler(msg_type, context, message):
            level = {
                QtMsgType.QtDebugMsg: logging.DEBUG,
                QtMsgType.QtInfoMsg: logging.INFO,
                QtMsgType.QtWarningMsg: logging.WARNING,
                QtMsgType.QtCriticalMsg: logging.ERROR,
                QtMsgType.QtFatalMsg: logging.CRITICAL,
            }.get(msg_type, logging.INFO)
            logger.log(level, "Qt: %s | category=%s | file=%s:%s",
                       safe(message), getattr(context, "category", ""),
                       getattr(context, "file", ""), getattr(context, "line", 0))
        _QT_MESSAGE_HANDLER = qt_message_handler  # retain Python callback for the Qt lifetime
        qInstallMessageHandler(_QT_MESSAGE_HANDLER)
    except Exception:
        logger.debug("Qt message handler was not installed", exc_info=True)


def configure_logging(root: Path) -> logging.Logger:
    """Enable verbose file logging in the executable directory."""
    global _HANDLER, _FAULTHANDLER_STREAM, _STDERR_TEE
    root = Path(root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    log_path = root / "broker_explorer_log.txt"

    logger = logging.getLogger(_LOGGER_NAME)
    logger.setLevel(logging.DEBUG)
    logger.propagate = False
    for old in list(logger.handlers):
        logger.removeHandler(old)
        try:
            old.close()
        except Exception:
            pass

    handler = logging.FileHandler(log_path, mode="a", encoding="utf-8", delay=False)
    handler.setLevel(logging.DEBUG)
    handler.setFormatter(RedactingFormatter(
        "%(asctime)s.%(msecs)03d %(levelname)s [%(process)d:%(threadName)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    ))
    logger.addHandler(handler)
    _HANDLER = handler
    _FAULTHANDLER_STREAM = handler.stream

    # Python-level shutdown messages sometimes bypass sys.excepthook. Tee stderr so
    # "Exception ignored on threading shutdown" and similar interpreter diagnostics
    # are captured whenever the runtime provides a stderr stream.
    if not isinstance(sys.stderr, _StderrTee):
        _STDERR_TEE = _StderrTee(sys.stderr, logger)
        sys.stderr = _STDERR_TEE

    _install_exception_hooks(logger)
    try:
        faulthandler.enable(file=handler.stream, all_threads=True)
    except Exception:
        logger.exception("Could not enable faulthandler")

    if "PySide6.QtCore" in sys.modules:
        install_qt_message_handler(logger)

    logger.info("=" * 72)
    logger.info("Broker Explorer logging enabled; file=%s", log_path)
    logger.info("Exception hooks installed: sys.excepthook, threading.excepthook, sys.unraisablehook=%s, stderr_tee=%s", hasattr(sys, "unraisablehook"), True)
    logger.info("Runtime: Python=%s executable=%s frozen=%s platform=%s cwd=%s",
                 sys.version.replace("\n", " "), sys.executable,
                 bool(getattr(sys, "frozen", False)), sys.platform, os.getcwd())
    return logger
