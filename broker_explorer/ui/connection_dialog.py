from __future__ import annotations

from PySide6.QtWidgets import (
    QDialog, QVBoxLayout, QHBoxLayout, QFormLayout, QTabWidget, QWidget, QLabel,
    QLineEdit, QComboBox, QSpinBox, QCheckBox, QTextEdit, QPushButton, QFileDialog,
    QMessageBox, QGroupBox, QScrollArea
)
from PySide6.QtCore import Qt
from ..models import ConnectionProfile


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
        cancel = QPushButton("Cancel"); cancel.clicked.connect(self.reject); buttons.addWidget(cancel)
        save = QPushButton("Save"); save.setDefault(True); save.clicked.connect(self._accept); buttons.addWidget(save)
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
        config = self._collect_config(); secrets = self._collect_secrets()
        try:
            result = self._connector().test_connection(config, secrets)
            QMessageBox.information(self, "Connection test", result)
        except Exception as exc:
            QMessageBox.critical(self, "Connection failed", str(exc))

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
