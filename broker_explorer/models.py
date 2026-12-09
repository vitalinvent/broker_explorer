from __future__ import annotations

from dataclasses import dataclass, field, asdict
from typing import Any
import uuid


@dataclass
class ConnectionProfile:
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    name: str = "New connection"
    connector_type: str = "kafka"
    enabled: bool = True
    config: dict[str, Any] = field(default_factory=dict)
    # Secrets are deliberately not included in exported/persisted profiles.

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ConnectionProfile":
        return cls(
            id=str(data.get("id") or uuid.uuid4()),
            name=str(data.get("name") or "Unnamed connection"),
            connector_type=str(data.get("connector_type") or "kafka"),
            enabled=bool(data.get("enabled", True)),
            config=dict(data.get("config") or {}),
        )


@dataclass
class Resource:
    name: str
    kind: str
    details: dict[str, Any] = field(default_factory=dict)


@dataclass
class MessageRecord:
    position: str = ""
    partition: str = ""
    key: Any = ""
    value: Any = ""
    timestamp: Any = ""
    headers: Any = field(default_factory=dict)
    raw: dict[str, Any] = field(default_factory=dict)

    def display_value(self) -> str:
        if isinstance(self.value, (dict, list)):
            import json
            return json.dumps(self.value, ensure_ascii=False)
        return str(self.value)
