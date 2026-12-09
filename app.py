from __future__ import annotations

import sys
from pathlib import Path
from PySide6.QtWidgets import QApplication, QMessageBox
from broker_explorer.registry import ConnectorRegistry
from broker_explorer.ui.main_window import MainWindow


def main() -> int:
    app = QApplication(sys.argv)
    app.setApplicationName("Broker Explorer")
    root = Path(sys.executable).resolve().parent if getattr(sys, "frozen", False) else Path(__file__).resolve().parent
    registry = ConnectorRegistry(root / "plugins")
    try:
        window = MainWindow(registry, root / "plugins")
        window.show()
        return app.exec()
    except Exception as exc:
        QMessageBox.critical(None, "Startup error", str(exc))
        raise


if __name__ == "__main__":
    raise SystemExit(main())
