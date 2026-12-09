from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from typing import Any
from .models import ConnectionProfile

APP_DIR_NAME = "BrokerExplorer"


def portable_root() -> Path:
    """Use ./data next to the executable/source for portable operation."""
    if getattr(sys, "frozen", False):
        return Path(sys.executable).resolve().parent
    return Path(__file__).resolve().parents[1]


def data_dir() -> Path:
    root = portable_root()
    marker = root / "portable.mode"
    if marker.exists() or (root / "BrokerExplorer.exe").exists() or (root / "run_windows.bat").exists():
        path = root / "data"
    else:
        base = os.environ.get("APPDATA") if os.name == "nt" else os.environ.get("XDG_CONFIG_HOME", str(Path.home() / ".config"))
        path = Path(base) / APP_DIR_NAME
    path.mkdir(parents=True, exist_ok=True)
    return path


class ConfigStore:
    def __init__(self) -> None:
        self.path = data_dir() / "connections.json"
        self.preferences_path = data_dir() / "preferences.json"
        self._session_secrets: dict[str, dict[str, Any]] = {}

    def load_connections(self) -> list[ConnectionProfile]:
        if not self.path.exists():
            return []
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            return [ConnectionProfile.from_dict(item) for item in raw.get("connections", [])]
        except Exception as exc:
            raise RuntimeError(f"Cannot read {self.path}: {exc}") from exc

    def save_connections(self, profiles: list[ConnectionProfile]) -> None:
        payload = {"format": 1, "connections": [p.to_dict() for p in profiles]}
        self.path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")

    def set_secrets(self, profile_id: str, secrets: dict[str, Any]) -> None:
        self._session_secrets[profile_id] = dict(secrets)

    def get_secrets(self, profile_id: str) -> dict[str, Any]:
        return dict(self._session_secrets.get(profile_id, {}))

    def load_preferences(self) -> dict[str, Any]:
        if self.preferences_path.exists():
            try:
                return json.loads(self.preferences_path.read_text(encoding="utf-8"))
            except Exception:
                pass
        return {"language": "English", "font_size": 10, "timeout": 10, "theme": "System", "highlight_json": True}

    def save_preferences(self, prefs: dict[str, Any]) -> None:
        self.preferences_path.write_text(json.dumps(prefs, ensure_ascii=False, indent=2), encoding="utf-8")

    def export_connections(self, filepath: str, profiles: list[ConnectionProfile]) -> None:
        Path(filepath).write_text(json.dumps({"format": 1, "connections": [p.to_dict() for p in profiles]}, ensure_ascii=False, indent=2), encoding="utf-8")

    def import_connections(self, filepath: str) -> list[ConnectionProfile]:
        raw = json.loads(Path(filepath).read_text(encoding="utf-8"))
        if not isinstance(raw, dict) or not isinstance(raw.get("connections"), list):
            raise ValueError("Invalid Broker Explorer connections file")
        return [ConnectionProfile.from_dict(item) for item in raw["connections"]]
