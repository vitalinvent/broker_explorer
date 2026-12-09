from __future__ import annotations

from PySide6.QtWidgets import (
    QDialog, QVBoxLayout, QHBoxLayout, QFormLayout, QTabWidget, QWidget, QLabel,
    QLineEdit, QComboBox, QSpinBox, QCheckBox, QTextEdit, QPushButton, QFileDialog,
    QMessageBox, QGroupBox, QScrollArea
)
from PySide6.QtCore import Qt, QObject, Signal, Slot
from PySide6.QtWidgets import QApplication
from concurrent.futures import ThreadPoolExecutor, wait as wait_futures
import logging
import time
import traceback
from ..logging_setup import safe_config, safe
from ..models import ConnectionProfile


class ConnectionTestSignals(QObject):
    succeeded = Signal(str)
    failed = Signal(str)


class ConnectionTestWorker:
    def __init__(self, connector, config, secrets, connector_type, signals):
        self.connector = connector
        self.config = dict(config)
        self.secrets = dict(secrets)
        self.connector_type = connector_type
        self.signals = signals
        self.log = logging.getLogger("broker_explorer.connection_test")

    def run(self):
        started = time.monotonic()
        self.log.info("Connection dialog test started: connector=%s config=%s secret_keys=%s",
                      self.connector_type, safe_config(self.config), sorted(self.secrets.keys()))
        try:
            result = self.connector.test_connection(self.config, self.secrets)
            self.log.info("Connection dialog test succeeded: connector=%s elapsed=%.3fs result_type=%s",
                          self.connector_type, time.monotonic() - started, type(result).__name__)
            self.signals.succeeded.emit(str(result))
        except BaseException as exc:
            self.log.exception("Connection dialog test FAILED: connector=%s elapsed=%.3fs",
                               self.connector_type, time.monotonic() - started)
            self.signals.failed.emit(safe(f"{type(exc).__name__}: {exc}\n\nTraceback:\n{traceback.format_exc()}"))


class FieldControl(QWidget):
    def __init__(self, spec: dict, value=None, secret_value=None, parent=None):
        super().__init__(parent)
        self.spec = spec
        self.kind = spec.get("type", "text")
        layout = QHBoxLayout(self); layout.setContentsMargins(0, 0, 0, 0)
        if self.kind in ("secret", "secret_text"):
            self.widget = QLineEdit()
            if self.kind == "secret": self.widget.setEchoMode(QLineEdit.EchoMode.Password)
            self.widget.setText(str(secret_value or ""))
            self.widget.setPlaceholderText("Session only; not written to connection file")
            layout.addWidget(self.widget)
        elif self.kind == "choice":
            self.widget = QComboBox(); self.widget.addItems(spec.get("choices", []))
            if value is not None:
                idx = self.widget.findText(str(value))
                if idx >= 0: self.widget.setCurrentIndex(idx)
            layout.addWidget(self.widget)
        elif self.kind == "int":
            self.widget = QSpinBox(); self.widget.setRange(0, 2_147_483_647)
            self.widget.setValue(int(value if value not in (None, "") else 0)); layout.addWidget(self.widget)
        elif self.kind == "bool":
            self.widget = QCheckBox(); self.widget.setChecked(bool(value)); layout.addWidget(self.widget)
        elif self.kind == "multiline":
            self.widget = QTextEdit(); self.widget.setMaximumHeight(90); self.widget.setPlainText(str(value or "")); layout.addWidget(self.widget)
        elif self.kind == "file":
            self.widget = QLineEdit(str(value or "")); layout.addWidget(self.widget)
            browse = QPushButton("Browse…"); browse.clicked.connect(self._browse); layout.addWidget(browse)
        else:
            self.widget = QLineEdit(str(value or "")); self.widget.setPlaceholderText(spec.get("placeholder", "")); layout.addWidget(self.widget)

    def _browse(self):
        path, _ = QFileDialog.getOpenFileName(self, "Select file")
        if path: self.widget.setText(path)

    def get_value(self):
        if self.kind in ("secret", "secret_text", "text", "file"): return self.widget.text()
        if self.kind == "choice": return self.widget.currentText()
        if self.kind == "int": return self.widget.value()
        if self.kind == "bool": return self.widget.isChecked()
        if self.kind == "multiline": return self.widget.toPlainText()
        return None


class ConnectionDialog(QDialog):
    def __init__(self, registry, profile: ConnectionProfile | None = None, secrets=None, parent=None):
        super().__init__(parent)
        self.registry = registry
        self.original = profile
        self.secret_values = dict(secrets or {})
        self.profile = profile or ConnectionProfile()
        self._test_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="BrokerExplorerTest")
        self._test_future = None
        self._test_executor_shutdown = False
        self._test_active = False
        self._test_signals = ConnectionTestSignals(self)
        self._test_signals.succeeded.connect(self._connection_test_succeeded)
        self._test_signals.failed.connect(self._connection_test_failed)
        self.setWindowTitle("Add Connection" if profile is None else "Edit Connection")
        self.resize(760, 650)
        self.fields: dict[str, FieldControl] = {}
        self._build()

    def _build(self):
        root = QVBoxLayout(self)
        top = QFormLayout()
        self.name_edit = QLineEdit(self.profile.name)
        self.type_combo = QComboBox()
        for cls in self.registry.all(): self.type_combo.addItem(cls.display_name, cls.type_id)
        idx = self.type_combo.findData(self.profile.connector_type)
        if idx >= 0: self.type_combo.setCurrentIndex(idx)
        top.addRow("Connection Name", self.name_edit)
        top.addRow("Connection Type", self.type_combo)
        root.addLayout(top)
        self.tabs = QTabWidget(); root.addWidget(self.tabs, 1)
        self.type_combo.currentIndexChanged.connect(self._rebuild_fields)
        self._rebuild_fields()
        buttons = QHBoxLayout()
        self.test_btn = QPushButton("Test Connection")
        self.test_btn.clicked.connect(self._test_connection)
        buttons.addWidget(self.test_btn); buttons.addStretch(1)
        self.cancel_btn = QPushButton("Cancel"); self.cancel_btn.clicked.connect(self.reject); buttons.addWidget(self.cancel_btn)
        self.save_btn = QPushButton("Save"); self.save_btn.setDefault(True); self.save_btn.clicked.connect(self._accept); buttons.addWidget(self.save_btn)
        root.addLayout(buttons)

    def _rebuild_fields(self):
        previous_config = self._collect_config() if self.fields else {}
        previous_secrets = self._collect_secrets() if self.fields else self.secret_values
        self.fields.clear(); self.tabs.clear()
        type_id = self.type_combo.currentData()
        cls = next(c for c in self.registry.all() if c.type_id == type_id)
        defaults = cls.default_config()
        defaults.update(self.profile.config if self.profile.connector_type == type_id else {})
        defaults.update(previous_config if previous_config and self.profile.connector_type == type_id else {})
        schema = cls.settings_schema() or {"Properties": []}
        for tab_name, specs in schema.items():
            page = QWidget(); page_layout = QVBoxLayout(page)
            form_widget = QWidget(); form = QFormLayout(form_widget)
            for spec in specs:
                key = spec["key"]
                field = FieldControl(spec, defaults.get(key), previous_secrets.get(key, self.secret_values.get(key)))
                self.fields[key] = field
                label = spec.get("label", key)
                if spec.get("required"): label += " *"
                form.addRow(label, field)
            page_layout.addWidget(form_widget)
            page_layout.addStretch(1)
            scroll = QScrollArea(); scroll.setWidgetResizable(True); scroll.setWidget(page)
            self.tabs.addTab(scroll, tab_name)
        self.profile.connector_type = type_id

    def _collect_config(self):
        result = {}
        for key, control in self.fields.items():
            if control.kind not in ("secret", "secret_text"):
                result[key] = control.get_value()
        return result

    def _collect_secrets(self):
        return {key: control.get_value() for key, control in self.fields.items() if control.kind in ("secret", "secret_text") and control.get_value()}

    def _connector(self):
        return self.registry.get(self.type_combo.currentData())

    def _test_connection(self):
        if self._test_active:
            return
        config = self._collect_config()
        secrets = self._collect_secrets()
        connector_type = self.type_combo.currentData()
        try:
            connector = self._connector()
            worker = ConnectionTestWorker(connector, config, secrets, connector_type, self._test_signals)
            self._test_active = True
            self.test_btn.setEnabled(False)
            self.cancel_btn.setEnabled(False)
            self.save_btn.setEnabled(False)
            self.test_btn.setText("Testing…")
            self._test_future = self._test_executor.submit(worker.run)
        except Exception as exc:
            if self._test_active:
                self._finish_connection_test()
            logging.getLogger("broker_explorer.connection_test").exception(
                "Could not start connection test: connector=%s", connector_type)
            QMessageBox.critical(self, "Connection failed", safe(str(exc)))

    def _shutdown_test_executor(self):
        if not self._test_executor_shutdown:
            self._test_executor.shutdown(wait=True, cancel_futures=False)
            self._test_executor_shutdown = True

    def reject(self):
        # Escape/QDialog.reject() must not destroy the receiver while a worker emits.
        if getattr(self, "_test_active", False):
            QMessageBox.information(self, "Connection test", "Wait for the connection test to finish before closing this dialog.")
            return
        self._shutdown_test_executor()
        super().reject()

    def accept(self):
        if getattr(self, "_test_active", False):
            return
        self._shutdown_test_executor()
        super().accept()

    def _finish_connection_test(self):
        self.test_btn.setEnabled(True)
        self.cancel_btn.setEnabled(True)
        self.save_btn.setEnabled(True)
        self.test_btn.setText("Test Connection")
        self._test_active = False

    @Slot(str)
    def _connection_test_succeeded(self, result):
        self._finish_connection_test()
        QMessageBox.information(self, "Connection test", result)

    @Slot(str)
    def _connection_test_failed(self, message):
        self._finish_connection_test()
        QMessageBox.critical(self, "Connection failed", message.split("\n\nTraceback:")[0])

    def closeEvent(self, event):
        if self._test_active or (self._test_future is not None and not self._test_future.done()):
            logger = logging.getLogger("broker_explorer.connection_test")
            logger.info("Connection dialog closing; waiting for Python test worker")
            _done, pending = wait_futures([self._test_future], timeout=20) if self._test_future else (set(), set())
            logger.info("Connection dialog test worker pending=%s", len(pending))
            QApplication.processEvents()
            if pending or self._test_active:
                logger.critical("Connection dialog worker did not finish before dialog close")
                QMessageBox.warning(self, "Connection test", "Connection test is still running. Wait for it to finish before closing this dialog.")
                event.ignore()
                return
        self._shutdown_test_executor()
        event.accept()

    def _accept(self):
        if not self.name_edit.text().strip():
            QMessageBox.warning(self, "Validation", "Connection Name is required."); return
        self.profile.name = self.name_edit.text().strip()
        self.profile.connector_type = self.type_combo.currentData()
        self.profile.config = self._collect_config()
        self.secret_values = self._collect_secrets()
        self.accept()

    def result_data(self):
        return self.profile, self.secret_values
