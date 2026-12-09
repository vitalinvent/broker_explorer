from __future__ import annotations

import csv
import json
import re
import sys
import traceback
import logging
import random
import uuid
from concurrent.futures import ThreadPoolExecutor, wait as wait_futures
from pathlib import Path
from typing import Any, Callable

from PySide6.QtCore import Qt, QObject, Signal, Slot, QTimer, QEvent
from PySide6.QtGui import QAction, QFont, QPainter, QColor
from PySide6.QtWidgets import (
    QMainWindow, QWidget, QVBoxLayout, QHBoxLayout, QSplitter, QTreeWidget,
    QTreeWidgetItem, QTabWidget, QTableWidget, QTableWidgetItem, QHeaderView,
    QLabel, QPushButton, QComboBox, QSpinBox, QLineEdit, QPlainTextEdit,
    QMessageBox, QFileDialog, QDialog, QFormLayout, QDialogButtonBox,
    QCheckBox, QGroupBox, QInputDialog, QMenu, QStatusBar, QApplication,
    QAbstractItemView, QProgressBar, QToolBar
)
from ..models import ConnectionProfile, Resource, MessageRecord
from ..config_store import ConfigStore
from ..logging_setup import safe_config, safe
from .connection_dialog import ConnectionDialog


ROLE_DATA = int(Qt.ItemDataRole.UserRole)


class WorkerSignals(QObject):
    finished = Signal(str, object)  # worker id, result
    failed = Signal(str, str)       # worker id, traceback text


class FunctionWorker:
    def __init__(self, fn: Callable, label: str, worker_id: str, signals: WorkerSignals):
        self.fn = fn
        self.label = label
        self.worker_id = worker_id
        self.signals = signals
        self.log = logging.getLogger("broker_explorer.worker")

    def run(self):
        started = __import__("time").monotonic()
        self.log.debug("Worker started: label=%s ident=%s", self.label, __import__("threading").get_ident())
        try:
            result = self.fn()
            self.log.debug("Worker succeeded: label=%s elapsed=%.3fs", self.label, __import__("time").monotonic() - started)
            self.signals.finished.emit(self.worker_id, result)
        except BaseException as exc:
            self.log.exception("Worker crashed: label=%s elapsed=%.3fs", self.label, __import__("time").monotonic() - started)
            self.signals.failed.emit(self.worker_id, safe(f"{type(exc).__name__}: {exc}\n\nTraceback:\n{traceback.format_exc()}"))


class AddMessageDialog(QDialog):
    def __init__(self, parent=None):
        super().__init__(parent)
        self.setWindowTitle("Add Message"); self.resize(650, 540)
        layout = QVBoxLayout(self); form = QFormLayout()
        self.partition = QSpinBox(); self.partition.setRange(-1, 1000000); self.partition.setValue(-1)
        self.key_format = QComboBox(); self.key_format.addItems(["String", "JSON", "Hex", "File"])
        self.value_format = QComboBox(); self.value_format.addItems(["String", "JSON", "Hex", "File"])
        self.key_edit = QLineEdit()
        self.value_edit = QPlainTextEdit(); self.value_edit.setPlaceholderText("Message payload")
        self.headers_edit = QPlainTextEdit(); self.headers_edit.setPlaceholderText("One header per line: name=value")
        form.addRow("Partition (-1 = auto)", self.partition)
        form.addRow("Key Format", self.key_format); form.addRow("Key", self.key_edit)
        form.addRow("Value Format", self.value_format); form.addRow("Value", self.value_edit)
        form.addRow("Headers", self.headers_edit); layout.addLayout(form)
        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel)
        buttons.accepted.connect(self.accept); buttons.rejected.connect(self.reject); layout.addWidget(buttons)

    @staticmethod
    def _parse(text: str, fmt: str):
        if fmt == "JSON": return json.loads(text) if text.strip() else None
        if fmt == "Hex": return bytes.fromhex(text) if text.strip() else b""
        if fmt == "File": return Path(text.strip()).read_bytes() if text.strip() else b""
        return text

    def values(self):
        headers = {}
        for line in self.headers_edit.toPlainText().splitlines():
            if "=" in line:
                k, v = line.split("=", 1); headers[k.strip()] = v.strip()
        return {
            "partition": None if self.partition.value() < 0 else self.partition.value(),
            "key": self._parse(self.key_edit.text(), self.key_format.currentText()),
            "value": self._parse(self.value_edit.toPlainText(), self.value_format.currentText()),
            "headers": headers,
        }


class PreferencesDialog(QDialog):
    def __init__(self, preferences, parent=None):
        super().__init__(parent); self.setWindowTitle("Preferences"); self.resize(420, 300)
        self.prefs = dict(preferences); layout = QVBoxLayout(self); form = QFormLayout()
        self.font_size = QSpinBox(); self.font_size.setRange(8, 24); self.font_size.setValue(int(self.prefs.get("font_size", 10)))
        self.timeout = QSpinBox(); self.timeout.setRange(1, 300); self.timeout.setValue(int(self.prefs.get("timeout", 10)))
        self.language = QComboBox(); self.language.addItems(["English", "Русский"]); self.language.setCurrentText(self.prefs.get("language", "English"))
        self.theme = QComboBox(); self.theme.addItems(["System", "Light", "Dark"]); self.theme.setCurrentText(self.prefs.get("theme", "System"))
        self.pretty = QCheckBox(); self.pretty.setChecked(bool(self.prefs.get("highlight_json", True)))
        form.addRow("Language preference (UI labels currently English)", self.language); form.addRow("Font size", self.font_size); form.addRow("Default timeout (sec)", self.timeout)
        form.addRow("Theme", self.theme); form.addRow("JSON pretty print", self.pretty); layout.addLayout(form)
        bb = QDialogButtonBox(QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel)
        bb.accepted.connect(self.accept); bb.rejected.connect(self.reject); layout.addWidget(bb)

    def values(self):
        return {"language": self.language.currentText(), "font_size": self.font_size.value(), "timeout": self.timeout.value(),
                "theme": self.theme.currentText(), "highlight_json": self.pretty.isChecked()}


class FindDialog(QDialog):
    def __init__(self, parent=None):
        super().__init__(parent); self.setWindowTitle("Find Messages"); self.resize(520, 160)
        layout = QVBoxLayout(self); form = QFormLayout()
        self.mode = QComboBox(); self.mode.addItems(["Contains", "RegEx", "JSONPath"])
        self.query = QLineEdit(); self.query.setPlaceholderText("Search text, regular expression or JSONPath expression")
        self.headers = QCheckBox("Include headers"); self.headers.setChecked(True)
        form.addRow("Mode", self.mode); form.addRow("Query", self.query); form.addRow("", self.headers)
        layout.addLayout(form)
        buttons = QHBoxLayout(); buttons.addStretch(1)
        find_btn = QPushButton("Find"); find_btn.setDefault(True); find_btn.clicked.connect(self.accept)
        cancel_btn = QPushButton("Cancel"); cancel_btn.clicked.connect(self.reject)
        buttons.addWidget(find_btn); buttons.addWidget(cancel_btn); layout.addLayout(buttons)

    def values(self): return self.mode.currentText(), self.query.text().strip(), self.headers.isChecked()


class LifeGrid(QWidget):
    """Hidden 64x64 Conway's Game of Life Easter egg, activated on demand."""
    GRID = 64

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setFixedSize(64, 64)
        self.setCursor(Qt.CursorShape.PointingHandCursor)
        self.cells = self._random_state()
        self.timer = QTimer(self)
        self.timer.setInterval(110)
        self.timer.timeout.connect(self.step)
        self._active = False

    def _random_state(self):
        return [[1 if random.random() < 0.24 else 0 for _ in range(self.GRID)] for _ in range(self.GRID)]

    def activate(self):
        if self._active:
            return
        self._active = True
        self.cells = self._random_state()
        self.show()
        self.timer.start()
        self.update()

    def step(self):
        old = self.cells
        new = [[0] * self.GRID for _ in range(self.GRID)]
        for y in range(self.GRID):
            for x in range(self.GRID):
                neighbours = sum(
                    old[(y + dy) % self.GRID][(x + dx) % self.GRID]
                    for dy in (-1, 0, 1) for dx in (-1, 0, 1) if dx or dy
                )
                new[y][x] = 1 if neighbours == 3 or (old[y][x] and neighbours == 2) else 0
        self.cells = new
        self.update()

    def mousePressEvent(self, event):
        x = min(63, max(0, int(event.position().x())))
        y = min(63, max(0, int(event.position().y())))
        self.cells[y][x] = 1 - self.cells[y][x]
        self.update()

    def paintEvent(self, event):
        painter = QPainter(self)
        painter.fillRect(self.rect(), QColor("#101820"))
        painter.setPen(Qt.PenStyle.NoPen)
        painter.setBrush(QColor("#62d6a5"))
        for y, row in enumerate(self.cells):
            for x, alive in enumerate(row):
                if alive:
                    painter.drawPoint(x, y)


class AboutDialog(QDialog):
    def __init__(self, parent=None):
        super().__init__(parent)
        self.setWindowTitle("About Broker Explorer")
        self.setFixedSize(590, 230)
        self.setCursor(Qt.CursorShape.PointingHandCursor)
        self._revealed = False
        layout = QVBoxLayout(self)
        header = QHBoxLayout()
        self.icon_slot = QLabel("64 × 64\nICON")
        self.icon_slot.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.icon_slot.setFixedSize(64, 64)
        self.icon_slot.setStyleSheet("border: 1px dashed #7b8794; color: #7b8794; font-size: 9px;")
        header.addWidget(self.icon_slot, 0, Qt.AlignmentFlag.AlignTop)
        self.life = LifeGrid(self)
        self.life.hide()
        header.addWidget(self.life, 0, Qt.AlignmentFlag.AlignTop)
        info = QLabel(
            "<b>Broker Explorer 0.1.3</b><br>Portable multi-broker administration client.<br><br>"
            "Apache Kafka · RabbitMQ · NATS JetStream · Redis Streams<br>Python + PySide6 · Copyright © 2026 Vi Tech (vitalinvent) . All rights reserved."
        )
        info.setWordWrap(True)
        header.addWidget(info, 1)
        layout.addLayout(header)
        layout.addStretch(1)
        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Ok)
        self.ok_button = buttons.button(QDialogButtonBox.StandardButton.Ok)
        self.ok_button.setCursor(Qt.CursorShape.ArrowCursor)
        buttons.accepted.connect(self.accept)
        layout.addWidget(buttons)

        # Watch the dialog and all child widgets: any click except OK reveals the game.
        self.installEventFilter(self)
        for child in self.findChildren(QWidget):
            child.installEventFilter(self)
            child.setCursor(Qt.CursorShape.PointingHandCursor)
        self.ok_button.setCursor(Qt.CursorShape.ArrowCursor)

    def eventFilter(self, watched, event):
        if event.type() == QEvent.Type.MouseButtonPress and watched is not self.ok_button:
            if not self._revealed:
                self._revealed = True
                self.icon_slot.hide()
                self.life.activate()
        return super().eventFilter(watched, event)


class MainWindow(QMainWindow):
    def __init__(self, registry, plugin_dir: Path):
        super().__init__()
        self.registry = registry
        self.log = logging.getLogger("broker_explorer.gui")
        self.store = ConfigStore()
        self.profiles = self.store.load_connections()
        self.preferences = self.store.load_preferences()
        self.plugin_dir = plugin_dir
        # Pure Python worker threads avoid Qt QThread teardown interactions in debuggers.
        # QObject signals marshal completion callbacks back to this GUI-thread object.
        self.executor = ThreadPoolExecutor(max_workers=4, thread_name_prefix="BrokerExplorer")
        self._executor_shutdown = False
        self._worker_callbacks: dict[str, tuple[Callable, Callable | None, str]] = {}
        self._worker_signals: dict[str, WorkerSignals] = {}
        self._worker_futures: dict[str, object] = {}
        self._shutting_down = False
        self.current_profile_id: str | None = None
        self.current_kind: str | None = None
        self.current_resource: str | None = None
        self.current_records: list[MessageRecord] = []
        self.connected_profile_ids: set[str] = set()
        self.profile_nodes: dict[str, dict[str, list[Resource]]] = {}
        self._building_tree = False
        self.setWindowTitle("Broker Explorer — Kafka / RabbitMQ / NATS / Redis Streams")
        self.resize(1440, 900)
        self._build_menu(); self._build_ui(); self._apply_preferences()
        self.refresh_tree()

    def _build_menu(self):
        menu = self.menuBar()
        file_menu = menu.addMenu("&File")
        self._action(file_menu, "Add New Connection…", self.add_connection, "Ctrl+N")
        self._action(file_menu, "Edit Connection…", self.edit_connection)
        file_menu.addSeparator()
        self._action(file_menu, "Import Connections…", self.import_connections)
        self._action(file_menu, "Export Connections…", self.export_connections)
        file_menu.addSeparator()
        self._action(file_menu, "Settings / Preferences…", self.preferences_dialog)
        file_menu.addSeparator(); self._action(file_menu, "Exit", self.close, "Ctrl+Q")

        tools = menu.addMenu("&Tools")
        self._action(tools, "Find Messages…", self.find_messages, "Ctrl+F")
        self._action(tools, "Export Messages…", self.export_messages)
        self._action(tools, "Import Messages…", self.import_messages)
        self._action(tools, "Generate Data…", self.generate_data)
        self._action(tools, "Script Generator…", self.script_generator)
        self._action(tools, "Compare Clusters…", self.compare_clusters)

        help_menu = menu.addMenu("&Help")
        self._action(help_menu, "Documentation", self.open_documentation)
        self._action(help_menu, "Check for Updates", lambda: QMessageBox.information(self, "Updates", "This portable build does not yet include an update service."))
        self._action(help_menu, "License / Register", lambda: QMessageBox.information(self, "License", "Community build — no license key required."))
        self._action(help_menu, "About", self.about)

    def _action(self, menu, text, slot, shortcut=None):
        action = QAction(text, self)
        if shortcut: action.setShortcut(shortcut)
        action.triggered.connect(slot); menu.addAction(action)
        return action

    def _build_ui(self):
        central = QWidget(); self.setCentralWidget(central); root = QVBoxLayout(central)
        toolbar = QToolBar("Main Toolbar"); toolbar.setMovable(False); self.addToolBar(toolbar)
        for text, slot in (("Add Connection", self.add_connection), ("Connect", self.connect_selected),
                           ("Edit", self.edit_connection), ("Disconnect", self.disconnect_selected),
                           ("Retrieve", self.retrieve_messages), ("Add Message", self.add_message)):
            action = QAction(text, self); action.triggered.connect(slot); toolbar.addAction(action)
        splitter = QSplitter(Qt.Orientation.Horizontal); root.addWidget(splitter, 1)
        left = QWidget(); left_layout = QVBoxLayout(left); left_layout.setContentsMargins(2, 2, 2, 2)
        left_head = QHBoxLayout(); left_head.addWidget(QLabel("Connections")); left_head.addStretch(1)
        add_btn = QPushButton("+"); add_btn.setToolTip("Add connection"); add_btn.setFixedWidth(30); add_btn.clicked.connect(self.add_connection)
        left_head.addWidget(add_btn); left_layout.addLayout(left_head)
        self.tree = QTreeWidget(); self.tree.setHeaderHidden(True); self.tree.setContextMenuPolicy(Qt.ContextMenuPolicy.CustomContextMenu)
        self.tree.itemClicked.connect(self.on_tree_clicked); self.tree.itemDoubleClicked.connect(self.on_tree_double_clicked)
        self.tree.customContextMenuRequested.connect(self.tree_context_menu); left_layout.addWidget(self.tree, 1)
        splitter.addWidget(left)

        right = QWidget(); right_layout = QVBoxLayout(right); right_layout.setContentsMargins(4, 2, 2, 2)
        self.workspace_title = QLabel("Select a connection or resource"); self.workspace_title.setStyleSheet("font-size: 15px; font-weight: 600; padding: 5px;")
        right_layout.addWidget(self.workspace_title)
        self.work_tabs = QTabWidget(); right_layout.addWidget(self.work_tabs, 1)
        prop_page = QWidget(); prop_layout = QVBoxLayout(prop_page)
        format_row = QHBoxLayout()
        self.key_content_type = QComboBox(); self.key_content_type.addItems(["Byte Array", "String", "JSON", "XML", "Avro", "Protobuf", "Integer", "Long", "Hex"])
        self.value_content_type = QComboBox(); self.value_content_type.addItems(["Byte Array", "String", "JSON", "XML", "Avro", "Protobuf", "Integer", "Long", "Hex"])
        format_row.addWidget(QLabel("Key Content Type")); format_row.addWidget(self.key_content_type)
        format_row.addWidget(QLabel("Value Content Type")); format_row.addWidget(self.value_content_type)
        format_update = QPushButton("Update"); format_update.clicked.connect(self.update_content_formats); format_row.addWidget(format_update)
        prop_layout.addLayout(format_row)
        self.properties_table = self._new_table(["Property", "Value"]); prop_layout.addWidget(self.properties_table, 1)
        self.work_tabs.addTab(prop_page, "Properties")
        config_page = QWidget(); cfg_layout = QVBoxLayout(config_page)
        self.config_table = self._new_table(["Parameter", "Value"]); cfg_layout.addWidget(self.config_table, 1)
        cfg_buttons = QHBoxLayout(); self.config_update = QPushButton("Update"); self.config_update.clicked.connect(self.update_config)
        cfg_buttons.addStretch(1); cfg_buttons.addWidget(self.config_update); cfg_layout.addLayout(cfg_buttons)
        self.work_tabs.addTab(config_page, "Config")
        self._build_data_tab()
        self._build_consumer_tab()
        splitter.addWidget(right); splitter.setStretchFactor(0, 0); splitter.setStretchFactor(1, 1); splitter.setSizes([300, 1140])
        self.setStatusBar(QStatusBar()); self.statusBar().showMessage("Ready")

    def _new_table(self, headers):
        table = QTableWidget(0, len(headers)); table.setHorizontalHeaderLabels(headers)
        table.horizontalHeader().setSectionResizeMode(QHeaderView.ResizeMode.Stretch)
        table.setSelectionBehavior(QAbstractItemView.SelectionBehavior.SelectRows)
        table.setSelectionMode(QAbstractItemView.SelectionMode.ExtendedSelection)
        table.setAlternatingRowColors(True)
        return table

    def _build_data_tab(self):
        page = QWidget(); layout = QVBoxLayout(page)
        controls = QHBoxLayout()
        self.position_combo = QComboBox(); self.position_combo.addItems(["Oldest", "Newest", "Specific Offset", "Timestamp"])
        self.offset_edit = QLineEdit(); self.offset_edit.setPlaceholderText("Offset / epoch milliseconds"); self.offset_edit.setMaximumWidth(190)
        self.limit_spin = QSpinBox(); self.limit_spin.setRange(1, 100000); self.limit_spin.setValue(100)
        self.retrieve_btn = QPushButton("Retrieve Messages"); self.retrieve_btn.clicked.connect(self.retrieve_messages)
        self.stop_btn = QPushButton("Stop"); self.stop_btn.setEnabled(False); self.stop_btn.setToolTip("Retrieve is a bounded one-shot operation in this build")
        self.add_msg_btn = QPushButton("Add Message"); self.add_msg_btn.clicked.connect(self.add_message)
        self.visualize_btn = QPushButton("Visualize"); self.visualize_btn.clicked.connect(self.visualize_messages)
        self.delete_msg_btn = QPushButton("Delete Selected"); self.delete_msg_btn.clicked.connect(self.delete_selected_messages)
        self.find_btn = QPushButton("Find"); self.find_btn.clicked.connect(self.find_messages)
        self.filter_edit = QLineEdit(); self.filter_edit.setPlaceholderText("Filter visible messages…"); self.filter_edit.textChanged.connect(self.apply_table_filter)
        for w in (QLabel("Start:"), self.position_combo, self.offset_edit, QLabel("Limit:"), self.limit_spin,
                  self.retrieve_btn, self.stop_btn, self.add_msg_btn, self.delete_msg_btn, self.find_btn, self.visualize_btn): controls.addWidget(w)
        layout.addLayout(controls); layout.addWidget(self.filter_edit)
        self.messages_table = self._new_table(["Partition", "Offset / ID", "Key", "Value", "Timestamp", "Headers"])
        self.messages_table.itemSelectionChanged.connect(self.on_message_selected); layout.addWidget(self.messages_table, 3)
        detail_tabs = QTabWidget(); self.detail_key = QPlainTextEdit(); self.detail_value = QPlainTextEdit(); self.detail_headers = QPlainTextEdit()
        for widget in (self.detail_key, self.detail_value, self.detail_headers): widget.setReadOnly(True); widget.setLineWrapMode(QPlainTextEdit.LineWrapMode.NoWrap)
        detail_tabs.addTab(self.detail_key, "Key"); detail_tabs.addTab(self.detail_value, "Value"); detail_tabs.addTab(self.detail_headers, "Headers")
        detail_group = QWidget(); detail_layout = QVBoxLayout(detail_group); detail_layout.setContentsMargins(0, 0, 0, 0)
        detail_layout.addWidget(detail_tabs, 1)
        detail_actions = QHBoxLayout(); detail_actions.addStretch(1)
        pretty_btn = QPushButton("Pretty Print"); pretty_btn.clicked.connect(self.pretty_print_detail)
        save_detail_btn = QPushButton("Save to File…"); save_detail_btn.clicked.connect(self.save_selected_message)
        detail_actions.addWidget(pretty_btn); detail_actions.addWidget(save_detail_btn); detail_layout.addLayout(detail_actions)
        layout.addWidget(detail_group, 2)
        self.work_tabs.addTab(page, "Data")

    def _build_consumer_tab(self):
        page = QWidget(); layout = QVBoxLayout(page)
        self.consumer_table = self._new_table(["Topic", "Partition", "Start Offset", "End Offset", "Consumer Offset", "Lag"])
        layout.addWidget(self.consumer_table, 1)
        controls = QHBoxLayout(); self.group_id_edit = QLineEdit(); self.group_id_edit.setPlaceholderText("Consumer group ID")
        self.offset_target = QComboBox(); self.offset_target.addItems(["Beginning", "End", "Specific Offset"])
        self.offset_value = QLineEdit(); self.offset_value.setPlaceholderText("Specific offset / Redis ID")
        self.update_offsets_btn = QPushButton("Update Offsets"); self.update_offsets_btn.clicked.connect(self.update_consumer_offsets)
        controls.addWidget(QLabel("Group:")); controls.addWidget(self.group_id_edit, 1); controls.addWidget(self.offset_target); controls.addWidget(self.offset_value); controls.addWidget(self.update_offsets_btn)
        layout.addLayout(controls); self.work_tabs.addTab(page, "Consumers / Offsets")

    def _apply_preferences(self):
        font = QApplication.font(); font.setPointSize(int(self.preferences.get("font_size", 10))); QApplication.setFont(font)
        theme = self.preferences.get("theme", "System")
        if theme == "Dark":
            self.setStyleSheet("QWidget { background: #252526; color: #e5e5e5; } QLineEdit, QPlainTextEdit, QTextEdit, QTreeWidget, QTableWidget, QComboBox, QSpinBox { background: #1e1e1e; color: #e5e5e5; border: 1px solid #555; } QPushButton { padding: 4px 8px; }")
        elif theme == "Light": self.setStyleSheet("")

    def run_async(self, fn, on_success, on_error=None, label="Working…"):
        if self._shutting_down:
            self.log.warning("Rejected background operation during shutdown: %s", label)
            return
        self.statusBar().showMessage(label)
        # Keep not-yet-completed futures even after the UI callback arrives; the
        # worker thread can still be returning from its final signal emission.
        self._worker_futures = {key: future for key, future in self._worker_futures.items() if not future.done()}
        self.log.info("Background operation queued: label=%s active=%s max=%s",
                      label, sum(not f.done() for f in self._worker_futures.values()), 4)
        worker_id = uuid.uuid4().hex
        signals = WorkerSignals(self)
        worker = FunctionWorker(fn, label, worker_id, signals)
        self._worker_callbacks[worker_id] = (on_success, on_error, label)
        self._worker_signals[worker_id] = signals
        # The receiver is a QObject living on the GUI thread, so AutoConnection
        # queues these emissions from the Python executor thread.
        signals.finished.connect(self._worker_finished)
        signals.failed.connect(self._worker_failed)
        try:
            self._worker_futures[worker_id] = self.executor.submit(worker.run)
        except Exception:
            self._worker_callbacks.pop(worker_id, None)
            self._worker_signals.pop(worker_id, None)
            self.log.exception("Could not submit worker to Python executor: label=%s", label)
            self._show_worker_error("Could not start background operation. See broker_explorer_log.txt when logging is enabled.")

    @Slot(str, object)
    def _worker_finished(self, worker_id, result):
        callbacks = self._worker_callbacks.pop(worker_id, None)
        self._worker_signals.pop(worker_id, None)
        if callbacks is None:
            self.log.warning("Result arrived for an unknown/expired worker id=%s", worker_id)
            return
        on_success, _on_error, label = callbacks
        self.log.info("Background operation completed: %s", label)
        try:
            on_success(result)
        except Exception:
            self.log.exception("Background success callback failed: %s", label)
            self._show_worker_error("Result handling failed. See broker_explorer_log.txt when logging is enabled.")

    @Slot(str, str)
    def _worker_failed(self, worker_id, message):
        callbacks = self._worker_callbacks.pop(worker_id, None)
        self._worker_signals.pop(worker_id, None)
        label = callbacks[2] if callbacks else "unknown operation"
        on_error = callbacks[1] if callbacks else None
        self.log.error("Background operation failed: %s; traceback follows\n%s", label, message)
        try:
            (on_error or self._show_worker_error)(message)
        except Exception:
            self.log.exception("Background error callback failed: %s", label)

    def _show_worker_error(self, message):
        self.log.error("Background operation failed: %s", message, exc_info=False)
        self.statusBar().showMessage("Operation failed", 5000)
        QMessageBox.critical(self, "Operation failed", message.split("\n\nTraceback")[0])

    def refresh_tree(self):
        self._building_tree = True; self.tree.clear()
        for profile in self.profiles:
            state = "●" if profile.enabled else "○"
            root = QTreeWidgetItem([f"{state} {profile.name}  [{profile.connector_type}]"])
            root.setData(0, ROLE_DATA, ("profile", profile.id, "", "")); root.setToolTip(0, "Double click or choose Connect")
            self.tree.addTopLevelItem(root)
            if profile.id in self.profile_nodes:
                for group, resources in self.profile_nodes[profile.id].items():
                    if not resources: continue
                    group_item = QTreeWidgetItem([group]); group_item.setData(0, ROLE_DATA, ("group", profile.id, group, "")); root.addChild(group_item)
                    for resource in resources:
                        display_name = resource.name
                        if resource.kind == "topic":
                            d = resource.details
                            bits = []
                            if "partition_count" in d: bits.append(f"P:{d['partition_count']}")
                            if "out_of_sync_replicas" in d: bits.append(f"OS:{d['out_of_sync_replicas']}")
                            if "replication_factor" in d: bits.append(f"RF:{d['replication_factor']}")
                            if "message_count" in d: bits.append(f"M:{d['message_count']}")
                            if d.get("size_human"): bits.append(f"S:{d['size_human']}")
                            if bits: display_name = f"{resource.name}  {'/'.join(bits)}"
                        item = QTreeWidgetItem([display_name]); item.setData(0, ROLE_DATA, ("resource", profile.id, resource.kind, resource.name))
                        item.setToolTip(0, json.dumps(resource.details, ensure_ascii=False, default=str))
                        group_item.addChild(item)
                        if resource.kind == "topic":
                            partitions = resource.details.get("partitions", [])
                            if partitions:
                                part_group = QTreeWidgetItem(["Partitions"]); item.addChild(part_group)
                                for part in partitions:
                                    part_item = QTreeWidgetItem([f"Partition {part}"])
                                    part_item.setData(0, ROLE_DATA, ("resource", profile.id, "partition", f"{resource.name}::{part}"))
                                    part_group.addChild(part_item)
                if profile.connector_type == "kafka":
                    local_group = QTreeWidgetItem(["Local Schemas"])
                    local_group.setData(0, ROLE_DATA, ("group", profile.id, "Local Schemas", ""))
                    root.addChild(local_group)
                    schema_dir = self.store.path.parent / "local_schemas"
                    schema_dir.mkdir(parents=True, exist_ok=True)
                    for schema_path in sorted(schema_dir.glob("*")):
                        if schema_path.is_file() and schema_path.suffix.lower() in (".avsc", ".proto", ".json", ".txt"):
                            schema_item = QTreeWidgetItem([schema_path.name])
                            schema_item.setData(0, ROLE_DATA, ("local_schema", profile.id, "local_schema", str(schema_path)))
                            local_group.addChild(schema_item)
                root.setExpanded(True)
        self._building_tree = False

    @property
    def _connected_nodes(self):
        return self.profile_nodes.get(self.current_profile_id, {})

    def _profile(self, profile_id):
        return next((p for p in self.profiles if p.id == profile_id), None)

    def _selected_data(self):
        item = self.tree.currentItem()
        return item.data(0, ROLE_DATA) if item else None

    def _context(self):
        if not self.current_profile_id or not self.current_kind or not self.current_resource:
            raise RuntimeError("Select a broker resource in the connection tree first.")
        profile = self._profile(self.current_profile_id)
        if not profile: raise RuntimeError("Connection profile was removed.")
        return profile, self.registry.get(profile.connector_type), self.store.get_secrets(profile.id), self.current_resource

    def _message_resource_supported(self, profile):
        allowed = {
            "kafka": {"topic", "partition"},
            "rabbitmq": {"queue", "exchange"},
            "nats": {"stream", "subject"},
            "redis_streams": {"redis_stream"},
        }
        return self.current_kind in allowed.get(profile.connector_type, set())

    def add_connection(self):
        dialog = ConnectionDialog(self.registry, parent=self)
        if dialog.exec() == QDialog.DialogCode.Accepted:
            profile, secrets = dialog.result_data(); self.profiles.append(profile); self.store.set_secrets(profile.id, secrets)
            self.store.save_connections(self.profiles); self.refresh_tree(); self.statusBar().showMessage(f"Added connection: {profile.name}", 4000)

    def edit_connection(self):
        data = self._selected_data()
        if not data: return
        profile_id = data[1]; profile = self._profile(profile_id)
        if not profile: return
        dialog = ConnectionDialog(self.registry, profile, self.store.get_secrets(profile_id), self)
        if dialog.exec() == QDialog.DialogCode.Accepted:
            edited, secrets = dialog.result_data(); self.store.set_secrets(edited.id, secrets)
            self.store.save_connections(self.profiles); self.refresh_tree()

    def tree_context_menu(self, pos):
        item = self.tree.itemAt(pos)
        if not item: return
        self.tree.setCurrentItem(item)
        data = item.data(0, ROLE_DATA)
        menu = QMenu(self)
        if data and data[0] == "profile":
            menu.addAction("Connect", self.connect_selected); menu.addAction("Edit…", self.edit_connection)
            menu.addAction("Disconnect", self.disconnect_selected); menu.addSeparator(); menu.addAction("Remove", self.remove_connection)
        elif data and data[0] == "resource":
            menu.addAction("Retrieve Messages", self.retrieve_messages); menu.addAction("Add Message…", self.add_message)
        menu.exec(self.tree.viewport().mapToGlobal(pos))

    def remove_connection(self):
        data = self._selected_data()
        if not data: return
        profile = self._profile(data[1])
        if profile and QMessageBox.question(self, "Remove connection", f"Remove '{profile.name}'?") == QMessageBox.StandardButton.Yes:
            self.profiles = [p for p in self.profiles if p.id != profile.id]
            self.profile_nodes.pop(profile.id, None); self.connected_profile_ids.discard(profile.id)
            if self.current_profile_id == profile.id: self.current_profile_id = None; self.current_kind = self.current_resource = None
            self.store.save_connections(self.profiles); self.refresh_tree(); self.clear_workspace()

    def connect_selected(self):
        data = self._selected_data()
        if not data or data[0] not in ("profile", "group", "resource"):
            QMessageBox.information(self, "Connect", "Select a connection in the left tree."); return
        profile = self._profile(data[1])
        if not profile: return
        self.current_profile_id = profile.id
        if data[0] == "profile":
            self.current_kind = self.current_resource = None
        elif data[0] == "resource":
            self.current_kind, self.current_resource = data[2], data[3]
        secrets = self.store.get_secrets(profile.id); config = dict(profile.config); connector_type = profile.connector_type
        self.log.info("Connect requested: profile_id=%s name=%s type=%s config=%s secret_keys=%s",
                      profile.id, profile.name, connector_type, safe_config(config), sorted(secrets.keys()))
        def task():
            started = __import__("time").monotonic()
            self.log.debug("Connector instance creation: type=%s profile_id=%s", connector_type, profile.id)
            connector = self.registry.get(connector_type)
            self.log.debug("Testing broker connection: profile_id=%s type=%s config=%s",
                           profile.id, connector_type, safe_config(config))
            test_started = __import__("time").monotonic()
            try:
                test_result = connector.test_connection(config, secrets)
                self.log.info("Broker connection test succeeded: profile_id=%s type=%s elapsed=%.3fs result=%s",
                              profile.id, connector_type, __import__("time").monotonic() - test_started, safe(test_result))
            except Exception:
                self.log.exception("Broker connection test FAILED: profile_id=%s type=%s config=%s",
                                   profile.id, connector_type, safe_config(config))
                raise
            metadata_started = __import__("time").monotonic()
            self.log.debug("Loading broker metadata: profile_id=%s type=%s", profile.id, connector_type)
            try:
                nodes = connector.list_resources(config, secrets)
            except Exception:
                self.log.exception("Broker metadata loading FAILED: profile_id=%s type=%s", profile.id, connector_type)
                raise
            counts = {k: len(v) for k, v in nodes.items()}
            sample_names = {k: [r.name for r in v[:20]] for k, v in nodes.items() if v}
            self.log.info("Metadata loaded: profile_id=%s groups=%s elapsed=%.3fs total_elapsed=%.3fs sample=%s",
                          profile.id, counts, __import__("time").monotonic() - metadata_started,
                          __import__("time").monotonic() - started, sample_names)
            return nodes
        self.run_async(task, lambda nodes: self._connected(profile.id, nodes), label=f"Connecting to {profile.name}…")

    def _connected(self, profile_id, nodes):
        self.log.info("Connected profile metadata applied: profile_id=%s", profile_id)
        self.connected_nodes = nodes
        self.profile_nodes[profile_id] = nodes
        self.connected_profile_ids.add(profile_id)
        self.refresh_tree(); self.statusBar().showMessage("Connected and refreshed metadata", 5000)
        self.current_profile_id = profile_id
        profile = self._profile(profile_id); self.workspace_title.setText(f"{profile.name} — connected")
        self._show_properties({"Connection": profile.name, "Type": profile.connector_type, **profile.config})

    def disconnect_selected(self):
        data = self._selected_data(); profile_id = data[1] if data else self.current_profile_id
        if profile_id == self.current_profile_id:
            self.current_profile_id = None; self.current_kind = self.current_resource = None
            self.profile_nodes.pop(profile_id, None); self.connected_profile_ids.discard(profile_id)
            self.connected_nodes = {}; self.refresh_tree(); self.clear_workspace(); self.statusBar().showMessage("Disconnected", 3000)

    def on_tree_clicked(self, item, column):
        data = item.data(0, ROLE_DATA)
        if not data: return
        if data[0] == "group":
            self.current_profile_id = data[1]; self.current_kind = self.current_resource = None
            self.connected_nodes = self.profile_nodes.get(data[1], {})
            self.workspace_title.setText(f"{data[2]}")
            return
        if data[0] == "profile":
            profile = self._profile(data[1]); self.current_profile_id = data[1]
            self.connected_nodes = self.profile_nodes.get(data[1], {})
            self.current_kind = self.current_resource = None
            if profile: self.workspace_title.setText(profile.name); self._show_properties({"Name": profile.name, "Type": profile.connector_type, **profile.config})
        elif data[0] == "local_schema":
            _, profile_id, kind, path = data
            self.current_profile_id = profile_id; self.current_kind = "local_schema"; self.current_resource = path
            try:
                self._show_properties({"Local Schema": Path(path).name, "Path": path, "Content": Path(path).read_text(encoding="utf-8")[:5000]})
            except Exception as exc:
                self._show_properties({"Local Schema": Path(path).name, "Path": path, "Error": str(exc)})
            self.workspace_title.setText(f"{Path(path).name}  [local schema]"); self.work_tabs.setCurrentIndex(0)
        elif data[0] == "resource":
            _, profile_id, kind, name = data
            self.log.info("Tree resource selected: profile_id=%s kind=%s resource=%s", profile_id, kind, name)
            self.current_profile_id, self.current_kind, self.current_resource = profile_id, kind, name
            self.connected_nodes = self.profile_nodes.get(profile_id, {})
            self.workspace_title.setText(f"{name}  [{kind}]")
            self.config_table.setRowCount(0)
            self._show_properties({"Resource": name, "Type": kind, "Connection": self._profile(profile_id).name if self._profile(profile_id) else ""})
            for group, resources in getattr(self, "connected_nodes", {}).items():
                match = next((r for r in resources if r.name == name and r.kind == kind), None)
                if match: self._show_properties({"Resource": name, "Type": kind, **match.details}); break
            if kind in ("consumer_group", "redis_group", "nats_consumer"):
                self.group_id_edit.setText(name.split(" / ")[-1]); self.work_tabs.setCurrentIndex(3)
                self._load_consumer_details(profile_id, kind, name)
            else:
                self.work_tabs.setCurrentIndex(0)
                if kind in ("topic", "partition", "redis_stream", "stream"):
                    self._load_resource_config(profile_id, kind, name)

    def on_tree_double_clicked(self, item, column):
        data = item.data(0, ROLE_DATA)
        if data and data[0] == "profile": self.connect_selected()
        elif data and data[0] == "resource":
            self.on_tree_clicked(item, column)
            profile = self._profile(self.current_profile_id) if self.current_profile_id else None
            if profile and self._message_resource_supported(profile):
                self.work_tabs.setCurrentIndex(2); self.retrieve_messages()


    def update_content_formats(self):
        if self.current_records:
            self._display_records(self.current_records)
        self.statusBar().showMessage(
            f"Display format applied: key={self.key_content_type.currentText()}, value={self.value_content_type.currentText()}", 5000)

    def _load_resource_config(self, profile_id, kind, resource):
        profile = self._profile(profile_id)
        if not profile: return
        connector = self.registry.get(profile.connector_type); config = dict(profile.config); secrets = self.store.get_secrets(profile_id)
        self.log.debug("Resource config request: profile_id=%s connector=%s kind=%s resource=%s config=%s",
                       profile_id, profile.connector_type, kind, resource, safe_config(config))
        def task():
            try:
                rows = connector.get_resource_config(config, secrets, resource)
                self.log.debug("Resource config loaded: resource=%s rows=%d", resource, len(rows))
                return rows
            except Exception:
                self.log.exception("Resource config request failed: resource=%s", resource)
                raise
        def done(rows):
            self.config_table.setRowCount(0)
            for key, value in rows:
                row = self.config_table.rowCount(); self.config_table.insertRow(row)
                self.config_table.setItem(row, 0, QTableWidgetItem(str(key)))
                self.config_table.setItem(row, 1, QTableWidgetItem(str(value)))
            self.config_table.setEditTriggers(QAbstractItemView.EditTrigger.DoubleClicked | QAbstractItemView.EditTrigger.EditKeyPressed)
        def failed(message):
            self.config_table.setRowCount(0)
            self.statusBar().showMessage("Resource configuration is unavailable for this adapter", 5000)
        self.run_async(task, done, failed, f"Loading configuration for {resource}…")

    def _load_consumer_details(self, profile_id, kind, group):
        profile = self._profile(profile_id)
        if not profile: return
        connector = self.registry.get(profile.connector_type); config = dict(profile.config); secrets = self.store.get_secrets(profile_id)
        self.log.debug("Consumer details request: profile_id=%s connector=%s kind=%s group=%s config=%s",
                       profile_id, profile.connector_type, kind, group, safe_config(config))
        def task():
            try:
                rows = connector.list_consumer_details(config, secrets, group)
                properties = connector.get_consumer_properties(config, secrets, group)
                self.log.info("Consumer details loaded: group=%s offset_rows=%d", group, len(rows))
                return rows, properties
            except Exception:
                self.log.exception("Consumer details loading failed: group=%s", group)
                raise
        def done(result):
            rows, properties = result
            self._show_properties({"Connection": profile.name, **properties})
            self.consumer_table.setRowCount(0)
            for item in rows:
                row = self.consumer_table.rowCount(); self.consumer_table.insertRow(row)
                for col, key in enumerate(["Topic", "Partition", "Start Offset", "End Offset", "Consumer Offset", "Lag"]):
                    value = item.get(key, "")
                    self.consumer_table.setItem(row, col, QTableWidgetItem(str(value)))
        def failed(message):
            self.consumer_table.setRowCount(0)
            self.statusBar().showMessage("Consumer details are not available for this broker/adapter", 5000)
        self.run_async(task, done, failed, f"Loading consumer details for {group}…")

    def clear_workspace(self):
        self.workspace_title.setText("Select a connection or resource")
        self.properties_table.setRowCount(0); self.config_table.setRowCount(0); self.messages_table.setRowCount(0); self.current_records = []

    def _show_properties(self, values: dict[str, Any]):
        self.properties_table.setRowCount(0)
        for key, value in values.items():
            row = self.properties_table.rowCount(); self.properties_table.insertRow(row)
            self.properties_table.setItem(row, 0, QTableWidgetItem(str(key)))
            if isinstance(value, (dict, list)): value = json.dumps(value, ensure_ascii=False, default=str)
            self.properties_table.setItem(row, 1, QTableWidgetItem(str(value)))

    def retrieve_messages(self):
        try: profile, connector, secrets, resource = self._context()
        except Exception as exc: QMessageBox.information(self, "Retrieve", str(exc)); return
        if not self._message_resource_supported(profile):
            QMessageBox.information(self, "Retrieve", "This resource is metadata-only in the current adapter. Select a topic, queue, stream or subject."); return
        if profile.connector_type == "rabbitmq" and self.current_kind == "exchange":
            QMessageBox.information(self, "Retrieve", "RabbitMQ exchanges are publish targets. Select a queue to preview messages."); return
        position = self.position_combo.currentText(); offset_text = self.offset_edit.text().strip()
        try: offset = int(offset_text) if offset_text else None
        except ValueError: QMessageBox.warning(self, "Offset", "Offset / timestamp must be an integer."); return
        config = dict(profile.config); profile_id = profile.id; kind = self.current_kind
        limit = self.limit_spin.value()
        self.log.info("Retrieve requested: profile_id=%s connector=%s kind=%s resource=%s position=%s offset=%s limit=%s config=%s",
                      profile_id, profile.connector_type, kind, resource, position, offset, limit, safe_config(config))
        def task():
            try:
                records = connector.retrieve_messages(config, secrets, resource, position, offset, limit)
                self.log.info("Retrieve succeeded: profile_id=%s resource=%s records=%d", profile_id, resource, len(records))
                return records
            except Exception:
                self.log.exception("Retrieve FAILED: profile_id=%s connector=%s resource=%s position=%s offset=%s limit=%s",
                                   profile_id, profile.connector_type, resource, position, offset, limit)
                raise
        self.retrieve_btn.setEnabled(False)
        def done(records):
            self.retrieve_btn.setEnabled(True); self.current_records = records; self._display_records(records)
            self.statusBar().showMessage(f"Retrieved {len(records)} message(s) from {resource}", 5000)
        def fail(msg):
            self.retrieve_btn.setEnabled(True); self._show_worker_error(msg)
        self.run_async(task, done, fail, f"Retrieving from {resource}…")

    def _display_records(self, records):
        self.messages_table.setRowCount(0)
        for record in records:
            row = self.messages_table.rowCount(); self.messages_table.insertRow(row)
            values = [record.partition, record.position,
                      self._format_content(record.key, self.key_content_type.currentText()),
                      self._format_content(record.value, self.value_content_type.currentText()),
                      str(record.timestamp), self._pretty_cell(record.headers)]
            for col, value in enumerate(values):
                item = QTableWidgetItem(value); item.setData(Qt.ItemDataRole.UserRole, row); self.messages_table.setItem(row, col, item)
        self.apply_table_filter()
        if records: self.messages_table.selectRow(0)

    def _format_content(self, value, content_type):
        if value is None: return ""
        if content_type in ("Hex", "Byte Array"):
            raw = value if isinstance(value, bytes) else str(value).encode("utf-8")
            return raw.hex()
        if content_type == "JSON":
            try:
                parsed = value if isinstance(value, (dict, list, int, float, bool)) else json.loads(value.decode("utf-8") if isinstance(value, bytes) else str(value))
                return json.dumps(parsed, ensure_ascii=False)
            except Exception:
                return self._pretty_cell(value)
        if content_type in ("Integer", "Long"):
            try: return str(int(value))
            except Exception: return self._pretty_cell(value)
        return self._pretty_cell(value)

    def _pretty_cell(self, value):
        if isinstance(value, (dict, list)): return json.dumps(value, ensure_ascii=False)
        if isinstance(value, bytes):
            try: return value.decode("utf-8")
            except Exception: return value.hex()
        return "" if value is None else str(value)

    def on_message_selected(self):
        rows = self.messages_table.selectionModel().selectedRows()
        if not rows: return
        idx = self.messages_table.item(rows[0].row(), 0).data(Qt.ItemDataRole.UserRole)
        if idx is None or idx >= len(self.current_records): return
        record = self.current_records[idx]
        self.detail_key.setPlainText(self._pretty_detail(record.key))
        self.detail_value.setPlainText(self._pretty_detail(record.value))
        self.detail_headers.setPlainText(self._pretty_detail(record.headers))

    def _pretty_detail(self, value):
        if isinstance(value, (dict, list)):
            return json.dumps(value, ensure_ascii=False, indent=2)
        if isinstance(value, bytes):
            try: return value.decode("utf-8")
            except Exception: return value.hex()
        text = "" if value is None else str(value)
        try: return json.dumps(json.loads(text), ensure_ascii=False, indent=2)
        except Exception: return text

    def apply_table_filter(self):
        needle = self.filter_edit.text().lower()
        for row in range(self.messages_table.rowCount()):
            text = " ".join(self.messages_table.item(row, col).text() if self.messages_table.item(row, col) else "" for col in range(self.messages_table.columnCount())).lower()
            self.messages_table.setRowHidden(row, bool(needle) and needle not in text)

    def add_message(self):
        try: profile, connector, secrets, resource = self._context()
        except Exception as exc: QMessageBox.information(self, "Add Message", str(exc)); return
        if not self._message_resource_supported(profile):
            QMessageBox.information(self, "Add Message", "Select a writable topic, queue, stream or subject first."); return
        dialog = AddMessageDialog(self)
        if dialog.exec() != QDialog.DialogCode.Accepted: return
        try: values = dialog.values()
        except Exception as exc: QMessageBox.warning(self, "Message format", str(exc)); return
        config = dict(profile.config)
        publish_resource = f"exchange::{resource}" if profile.connector_type == "rabbitmq" and self.current_kind == "exchange" else resource
        value = values["value"]
        self.log.info("Publish requested: profile_id=%s connector=%s resource=%s key_present=%s value_type=%s value_size=%s header_names=%s partition=%s config=%s",
                      profile.id, profile.connector_type, publish_resource, values["key"] is not None,
                      type(value).__name__, len(value) if hasattr(value, "__len__") else None,
                      sorted(values["headers"].keys()), values["partition"], safe_config(config))
        def task():
            try:
                result = connector.publish_message(config, secrets, publish_resource, values["key"], value, values["headers"], values["partition"])
                self.log.info("Publish succeeded: profile_id=%s resource=%s result=%s", profile.id, publish_resource, safe(result))
                return result
            except Exception:
                self.log.exception("Publish FAILED: profile_id=%s connector=%s resource=%s", profile.id, profile.connector_type, publish_resource)
                raise
        self.run_async(task, lambda result: self.statusBar().showMessage(result, 8000), label="Publishing message…")

    def delete_selected_messages(self):
        rows = self.messages_table.selectionModel().selectedRows()
        if not rows: QMessageBox.information(self, "Delete", "Select one or more messages first."); return
        try: profile, connector, secrets, resource = self._context()
        except Exception as exc: QMessageBox.information(self, "Delete", str(exc)); return
        selected = []
        for row in rows:
            idx = self.messages_table.item(row.row(), 0).data(Qt.ItemDataRole.UserRole)
            if idx is not None and idx < len(self.current_records): selected.append(self.current_records[idx])
        if QMessageBox.question(self, "Delete messages", f"Delete {len(selected)} selected message(s)?") != QMessageBox.StandardButton.Yes: return
        config = dict(profile.config)
        self.log.warning("Delete requested: profile_id=%s connector=%s resource=%s record_count=%d positions=%s",
                         profile.id, profile.connector_type, resource, len(selected),
                         [(r.partition, r.position) for r in selected])
        self.run_async(lambda: connector.delete_messages(config, secrets, resource, selected),
                       lambda result: (self.statusBar().showMessage(result, 5000), self.retrieve_messages()), label="Deleting messages…")


    def pretty_print_detail(self):
        rows = self.messages_table.selectionModel().selectedRows()
        if not rows: return
        self.on_message_selected()
        self.statusBar().showMessage("JSON values are pretty-printed in the message detail panes", 4000)

    def save_selected_message(self):
        rows = self.messages_table.selectionModel().selectedRows()
        if not rows: QMessageBox.information(self, "Save Message", "Select a message first."); return
        idx = self.messages_table.item(rows[0].row(), 0).data(Qt.ItemDataRole.UserRole)
        if idx is None or idx >= len(self.current_records): return
        record = self.current_records[idx]
        path, _ = QFileDialog.getSaveFileName(self, "Save message", "message.json", "JSON (*.json);;Text (*.txt);;All files (*)")
        if not path: return
        try:
            if path.lower().endswith(".txt"):
                content = "KEY\n" + self._pretty_detail(record.key) + "\n\nVALUE\n" + self._pretty_detail(record.value) + "\n\nHEADERS\n" + self._pretty_detail(record.headers)
            else:
                content = json.dumps({"partition": record.partition, "position": record.position, "key": record.key,
                                      "value": record.value, "timestamp": record.timestamp, "headers": record.headers},
                                     ensure_ascii=False, indent=2, default=lambda x: {"__bytes_hex__": x.hex()} if isinstance(x, bytes) else str(x))
            Path(path).write_text(content, encoding="utf-8")
            self.statusBar().showMessage(f"Saved message to {path}", 5000)
        except Exception as exc: QMessageBox.critical(self, "Save Message", str(exc))

    def visualize_messages(self):
        if not self.current_records:
            QMessageBox.information(self, "Visualize", "Retrieve messages first."); return
        counts = {}
        for record in self.current_records:
            label = str(record.partition or "n/a")
            counts[label] = counts.get(label, 0) + 1
        lines = [f"Messages loaded: {len(self.current_records)}", f"Partitions / shards: {len(counts)}", "", "Records by partition:"]
        max_count = max(counts.values()) if counts else 1
        for label, count in sorted(counts.items()):
            lines.append(f"{label:>12}: {'█' * max(1, int(36 * count / max_count))} {count}")
        dialog = QDialog(self); dialog.setWindowTitle("Message Visualization"); dialog.resize(540, 360); layout = QVBoxLayout(dialog)
        output = QPlainTextEdit(); output.setReadOnly(True); output.setPlainText("\n".join(lines)); layout.addWidget(output)
        close = QPushButton("Close"); close.clicked.connect(dialog.accept); layout.addWidget(close); dialog.exec()

    def find_messages(self):
        if not self.current_resource:
            QMessageBox.information(self, "Find Messages", "Select a topic, queue, stream or subject first."); return
        dialog = FindDialog(self)
        if dialog.exec() != QDialog.DialogCode.Accepted: return
        mode, query, include_headers = dialog.values()
        if not query: return
        try:
            regex = re.compile(query, re.IGNORECASE) if mode == "RegEx" else None
            jsonpath = None
            if mode == "JSONPath":
                try:
                    from jsonpath_ng.ext import parse as parse_jsonpath
                    jsonpath = parse_jsonpath(query)
                except ImportError:
                    QMessageBox.warning(self, "JSONPath", "Install jsonpath-ng to enable JSONPath search: pip install jsonpath-ng"); return
                except Exception as exc:
                    QMessageBox.warning(self, "JSONPath", str(exc)); return
        except re.error as exc:
            QMessageBox.warning(self, "Regex", str(exc)); return

        def matches(record):
            if mode == "JSONPath":
                document = {"key": record.key, "value": record.value, "headers": record.headers,
                            "partition": record.partition, "offset": record.position, "timestamp": record.timestamp}
                try: return bool(jsonpath.find(document))
                except Exception: return False
            parts = [self._pretty_cell(record.key), self._pretty_cell(record.value)]
            if include_headers: parts.append(self._pretty_cell(record.headers))
            text = " ".join(parts)
            return bool(regex.search(text)) if regex else query.lower() in text.lower()

        def finish(records):
            found = [record for record in records if matches(record)]
            self.current_records = found; self._display_records(found)
            self.statusBar().showMessage(f"Found {len(found)} match(es) in {len(records)} retrieved record(s) from {self.current_resource}", 7000)

        if self.current_records:
            finish(list(self.current_records))
            return
        try: profile, connector, secrets, resource = self._context()
        except Exception as exc: QMessageBox.information(self, "Find Messages", str(exc)); return
        config = dict(profile.config); limit = self.limit_spin.value()
        self.run_async(lambda: connector.retrieve_messages(config, secrets, resource, "Oldest", None, limit), finish,
                       label=f"Searching up to {limit} messages in {resource}…")

    def export_messages(self):
        if not self.current_records: QMessageBox.information(self, "Export", "No messages loaded."); return
        path, selected = QFileDialog.getSaveFileName(self, "Export messages", "messages.json", "JSON (*.json);;CSV (*.csv)")
        if not path: return
        try:
            if path.lower().endswith(".csv"):
                with open(path, "w", newline="", encoding="utf-8") as f:
                    writer = csv.DictWriter(f, fieldnames=["partition", "position", "key", "value", "timestamp", "headers"]); writer.writeheader()
                    for r in self.current_records: writer.writerow({"partition": r.partition, "position": r.position, "key": self._pretty_cell(r.key), "value": self._pretty_cell(r.value), "timestamp": r.timestamp, "headers": self._pretty_cell(r.headers)})
            else:
                Path(path).write_text(json.dumps([r.__dict__ for r in self.current_records], ensure_ascii=False, indent=2, default=str), encoding="utf-8")
            self.statusBar().showMessage(f"Exported {len(self.current_records)} record(s)", 5000)
        except Exception as exc: QMessageBox.critical(self, "Export failed", str(exc))

    def import_messages(self):
        try: profile, connector, secrets, resource = self._context()
        except Exception as exc: QMessageBox.information(self, "Import", str(exc)); return
        if not self._message_resource_supported(profile):
            QMessageBox.information(self, "Import", "Select a writable topic, queue, stream or subject first."); return
        path, _ = QFileDialog.getOpenFileName(self, "Import messages", "", "JSON / JSONL (*.json *.jsonl);;CSV (*.csv);;All files (*)")
        if not path: return
        try:
            if path.lower().endswith(".csv"):
                with open(path, newline="", encoding="utf-8") as f: rows = list(csv.DictReader(f))
            else:
                raw = Path(path).read_text(encoding="utf-8")
                try: rows = json.loads(raw)
                except json.JSONDecodeError: rows = [json.loads(line) for line in raw.splitlines() if line.strip()]
            if isinstance(rows, dict): rows = [rows]
            if not isinstance(rows, list): raise ValueError("Import file must contain a JSON array, JSONL or CSV records.")
        except Exception as exc: QMessageBox.critical(self, "Import failed", str(exc)); return
        if QMessageBox.question(self, "Import", f"Publish {len(rows)} record(s) to {resource}?") != QMessageBox.StandardButton.Yes: return
        config = dict(profile.config)
        publish_resource = f"exchange::{resource}" if profile.connector_type == "rabbitmq" and self.current_kind == "exchange" else resource
        def task():
            sent = 0
            for row in rows:
                key = row.get("key")
                value = row.get("value", row)
                headers = row.get("headers") if isinstance(row.get("headers"), dict) else {}
                connector.publish_message(config, secrets, publish_resource, key, value, headers)
                sent += 1
            return f"Published {sent} message(s)."
        self.run_async(task, lambda msg: self.statusBar().showMessage(msg, 8000), label="Importing messages…")

    def generate_data(self):
        try: profile, connector, secrets, resource = self._context()
        except Exception as exc: QMessageBox.information(self, "Generate Data", str(exc)); return
        if not self._message_resource_supported(profile):
            QMessageBox.information(self, "Generate Data", "Select a writable topic, queue, stream or subject first."); return
        count, ok = QInputDialog.getInt(self, "Generate Data", "Number of messages", 10, 1, 10000)
        if not ok: return
        prefix, ok = QInputDialog.getText(self, "Generate Data", "Value prefix", text="test-message")
        if not ok: return
        config = dict(profile.config)
        publish_resource = f"exchange::{resource}" if profile.connector_type == "rabbitmq" and self.current_kind == "exchange" else resource
        def task():
            import time
            for i in range(count):
                value = {"type": "generated", "index": i, "message": f"{prefix}-{i}", "created_at": time.time()}
                connector.publish_message(config, secrets, publish_resource, str(i), value, {"generator": "Broker Explorer"})
            return f"Generated {count} message(s) in {resource}."
        self.run_async(task, lambda msg: self.statusBar().showMessage(msg, 8000), label="Generating test data…")

    def script_generator(self):
        try: profile, connector, secrets, resource = self._context()
        except Exception as exc: QMessageBox.information(self, "Script Generator", str(exc)); return
        if profile.connector_type == "kafka":
            script = f"# Kafka CLI examples for {profile.name}\nkafka-topics.sh --bootstrap-server '{profile.config.get('bootstrap_servers','localhost:9092')}' --describe --topic '{resource}'\nkafka-console-consumer.sh --bootstrap-server '{profile.config.get('bootstrap_servers','localhost:9092')}' --topic '{resource}' --from-beginning\n"
        elif profile.connector_type == "rabbitmq":
            script = f"# RabbitMQ examples for {profile.name}\nrabbitmqadmin -V '{profile.config.get('virtual_host','/')}' get queue='{resource}' count=100\nrabbitmqadmin -V '{profile.config.get('virtual_host','/')}' publish exchange='{profile.config.get('exchange','')}' routing_key='{resource}' payload='{{\"hello\":\"world\"}}'\n"
        elif profile.connector_type == "nats":
            script = f"# NATS CLI examples for {profile.name}\nnats stream info '{resource}'\nnats stream view '{resource}'\nnats pub '{resource}' '{{\"hello\":\"world\"}}'\n"
        else:
            script = f"# Redis CLI examples for {profile.name}\nredis-cli XINFO STREAM '{resource}'\nredis-cli XRANGE '{resource}' - + COUNT 100\nredis-cli XADD '{resource}' '*' hello world\n"
        dialog = QDialog(self); dialog.setWindowTitle("Generated CLI Script"); dialog.resize(760, 420); layout = QVBoxLayout(dialog)
        edit = QPlainTextEdit(); edit.setPlainText(script); layout.addWidget(edit)
        bb = QDialogButtonBox(QDialogButtonBox.StandardButton.Save | QDialogButtonBox.StandardButton.Close)
        bb.button(QDialogButtonBox.StandardButton.Save).clicked.connect(lambda: self._save_text(edit.toPlainText()))
        bb.rejected.connect(dialog.reject); bb.accepted.connect(dialog.accept); layout.addWidget(bb); dialog.exec()

    def _save_text(self, text):
        path, _ = QFileDialog.getSaveFileName(self, "Save script", "broker_script.sh", "Shell script (*.sh);;Batch file (*.bat);;All files (*)")
        if path: Path(path).write_text(text, encoding="utf-8")

    def compare_clusters(self):
        profiles = [p for p in self.profiles if p.id in self.connected_profile_ids]
        if len(profiles) < 2:
            QMessageBox.information(self, "Compare Clusters", "Connect at least two saved connection profiles first."); return
        labels = [p.name for p in profiles]
        first, ok = QInputDialog.getItem(self, "Compare Clusters", "First cluster:", labels, 0, False)
        if not ok: return
        second_labels = [name for name in labels if name != first]
        second, ok = QInputDialog.getItem(self, "Compare Clusters", "Second cluster:", second_labels, 0, False)
        if not ok: return
        a = next(p for p in profiles if p.name == first); b = next(p for p in profiles if p.name == second)
        def task():
            outputs = []
            for profile in (a, b):
                connector = self.registry.get(profile.connector_type)
                nodes = connector.list_resources(dict(profile.config), self.store.get_secrets(profile.id))
                outputs.append({group: {r.name for r in resources if r.kind not in ("info", "service")} for group, resources in nodes.items()})
            lines = [f"Comparison: {a.name}  vs  {b.name}", ""]
            for group in sorted(set(outputs[0]) | set(outputs[1])):
                left = outputs[0].get(group, set()); right = outputs[1].get(group, set())
                lines += [f"[{group}]", "  Only in first: " + (", ".join(sorted(left-right)) or "—"),
                          "  Only in second: " + (", ".join(sorted(right-left)) or "—"),
                          "  Common: " + str(len(left & right)), ""]
            return "\n".join(lines)
        def done(result):
            dialog = QDialog(self); dialog.setWindowTitle("Cluster Comparison"); dialog.resize(760, 520); layout = QVBoxLayout(dialog)
            output = QPlainTextEdit(); output.setReadOnly(True); output.setPlainText(result); layout.addWidget(output)
            button = QPushButton("Close"); button.clicked.connect(dialog.accept); layout.addWidget(button); dialog.exec()
        self.run_async(task, done, label="Comparing cluster metadata…")

    def update_config(self):
        try: profile, connector, secrets, resource = self._context()
        except Exception as exc: QMessageBox.information(self, "Config", str(exc)); return
        values = {}
        for row in range(self.config_table.rowCount()):
            key_item = self.config_table.item(row, 0); value_item = self.config_table.item(row, 1)
            if key_item and value_item: values[key_item.text()] = value_item.text()
        if not values:
            QMessageBox.information(self, "Config", "No configuration values loaded."); return
        if QMessageBox.question(self, "Update configuration", f"Apply {len(values)} configuration value(s) to {resource}?") != QMessageBox.StandardButton.Yes: return
        self.run_async(lambda: connector.update_resource_config(dict(profile.config), secrets, resource, values),
                       lambda msg: self.statusBar().showMessage(msg, 7000), label="Updating resource configuration…")

    def update_consumer_offsets(self):
        try: profile, connector, secrets, resource = self._context()
        except Exception as exc: QMessageBox.information(self, "Offsets", str(exc)); return
        group = self.group_id_edit.text().strip()
        if not group: QMessageBox.warning(self, "Offsets", "Enter a consumer group ID."); return
        target = self.offset_target.currentText()
        offset = "beginning" if target == "Beginning" else ("end" if target == "End" else self.offset_value.text().strip())
        if target == "Specific Offset" and not offset:
            QMessageBox.warning(self, "Offsets", "Enter a specific offset / entry ID."); return
        row = self.consumer_table.currentRow()
        if row < 0: QMessageBox.information(self, "Offsets", "Select a topic/partition row first."); return
        topic_item = self.consumer_table.item(row, 0); part_item = self.consumer_table.item(row, 1)
        if not topic_item or not part_item: return
        topic = topic_item.text(); partition = int(part_item.text())
        self.run_async(lambda: connector.move_consumer_offset(profile.config, secrets, group, topic, partition, offset),
                       lambda msg: self.statusBar().showMessage(msg, 7000), label="Updating consumer offset…")

    def import_connections(self):
        path, _ = QFileDialog.getOpenFileName(self, "Import connections", "", "JSON (*.json)")
        if not path: return
        try:
            imported = self.store.import_connections(path)
            existing_ids = {p.id for p in self.profiles}
            for p in imported:
                if p.id in existing_ids: p.id = __import__("uuid").uuid4().__str__()
                self.profiles.append(p)
            self.store.save_connections(self.profiles); self.refresh_tree()
            QMessageBox.information(self, "Import", f"Imported {len(imported)} profile(s). Credentials are not included in exported files and must be entered again.")
        except Exception as exc: QMessageBox.critical(self, "Import failed", str(exc))

    def export_connections(self):
        path, _ = QFileDialog.getSaveFileName(self, "Export connections", "connections.json", "JSON (*.json)")
        if not path: return
        try:
            self.store.export_connections(path, self.profiles)
            QMessageBox.information(self, "Export", "Connection profiles exported. Session credentials were excluded.")
        except Exception as exc: QMessageBox.critical(self, "Export failed", str(exc))

    def preferences_dialog(self):
        dialog = PreferencesDialog(self.preferences, self)
        if dialog.exec() == QDialog.DialogCode.Accepted:
            self.preferences = dialog.values(); self.store.save_preferences(self.preferences); self._apply_preferences()

    def open_documentation(self):
        readme = self.plugin_dir.parent / "README.md"
        if readme.exists():
            from PySide6.QtGui import QDesktopServices
            from PySide6.QtCore import QUrl
            QDesktopServices.openUrl(QUrl.fromLocalFile(str(readme)))
        else:
            QMessageBox.information(self, "Documentation", "See README.md and docs/ in the application folder.")

    def about(self):
        self.log.info("About dialog opened")
        AboutDialog(self).exec()

    def _open_url(self, url):
        from PySide6.QtGui import QDesktopServices
        from PySide6.QtCore import QUrl
        QDesktopServices.openUrl(QUrl(url))

    def closeEvent(self, event):
        self._shutting_down = True
        try:
            self.store.save_connections(self.profiles)
        except Exception:
            self.log.exception("Failed to save connection profiles during exit")
        futures = list(self._worker_futures.values())
        active = sum(not future.done() for future in futures)
        self.log.info("Application closing; waiting for Python worker threads: active=%s retained=%s",
                      active, len(self._worker_callbacks))
        try:
            _done, pending = wait_futures(futures, timeout=20) if futures else (set(), set())
            self.log.info("Python worker shutdown pending=%s", len(pending))
            if pending:
                self.log.critical("Broker operations still active during close; refusing to destroy the executor")
                self._shutting_down = False
                QMessageBox.warning(self, "Background operation", "A broker operation is still running. Wait for it to finish, then close the application.")
                event.ignore()
                return
            self.executor.shutdown(wait=True, cancel_futures=False)
            self._executor_shutdown = True
            QApplication.processEvents()
        except Exception:
            self.log.exception("Failed while waiting for Python worker threads")
        self.log.info("Application closing complete")
        event.accept()
