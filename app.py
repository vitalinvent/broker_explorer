from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path


def _arguments(argv: list[str]) -> tuple[bool, list[str]]:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("-logenable", "--logenable", action="store_true")
    args, remaining = parser.parse_known_args(argv[1:])
    return bool(args.logenable), [argv[0], *remaining]


def main() -> int:
    log_enabled, qt_argv = _arguments(sys.argv)
    root = Path(sys.executable).resolve().parent if getattr(sys, "frozen", False) else Path(__file__).resolve().parent
    if log_enabled:
        from broker_explorer.logging_setup import configure_logging
        logger = configure_logging(root)
    else:
        logger = logging.getLogger("broker_explorer")
        logger.addHandler(logging.NullHandler())

    logger.info("GUI bootstrap; remaining_qt_argument_count=%d", max(0, len(qt_argv) - 1))
    try:
        from PySide6.QtWidgets import QApplication, QMessageBox
        from broker_explorer.logging_setup import install_qt_message_handler
        install_qt_message_handler(logger)
        from broker_explorer.registry import ConnectorRegistry
        from broker_explorer.ui.main_window import MainWindow

        app = QApplication(qt_argv)
        app.setApplicationName("Broker Explorer")
        app.setOrganizationName("Broker Explorer")
        registry = ConnectorRegistry(root / "plugins")
        logger.info("Connector registry ready: %s", [c.type_id for c in registry.all()])
        window = MainWindow(registry, root / "plugins")
        window.show()
        exit_code = int(app.exec())
        logger.info("Qt event loop finished with exit_code=%s", exit_code)
        # Qt can return -1 on some shutdown/error paths. On Windows this becomes
        # 0xffffffff when passed to SystemExit, which triggered a CPython 3.13.0 bug.
        if exit_code < 0:
            logger.error("Negative Qt exit status normalized to 1: original_exit_code=%s", exit_code)
            return 1
        return exit_code
    except Exception as exc:
        logger.exception("Fatal startup / GUI failure")
        try:
            from PySide6.QtWidgets import QMessageBox
            QMessageBox.critical(None, "Startup error", str(exc))
        except Exception:
            print(f"Fatal Broker Explorer error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
