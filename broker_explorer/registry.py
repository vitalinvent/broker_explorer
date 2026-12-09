from __future__ import annotations

import importlib.util
import inspect
import sys
import logging
from pathlib import Path
from typing import Type
from .base import BrokerConnector
from .connectors.kafka import KafkaConnector
from .connectors.rabbitmq import RabbitMQConnector
from .connectors.nats import NATSConnector
from .connectors.redis_streams import RedisStreamsConnector

_LOG = logging.getLogger("broker_explorer.registry")


class ConnectorRegistry:
    def __init__(self, plugin_dir: Path | None = None) -> None:
        self._types: dict[str, Type[BrokerConnector]] = {}
        for cls in (KafkaConnector, RabbitMQConnector, NATSConnector, RedisStreamsConnector):
            self.register(cls)
        if plugin_dir:
            self.load_plugins(plugin_dir)

    def register(self, cls: Type[BrokerConnector]) -> None:
        if not inspect.isclass(cls) or not issubclass(cls, BrokerConnector) or cls is BrokerConnector:
            raise TypeError("Connector plugin must subclass BrokerConnector")
        if not getattr(cls, "type_id", "base") or cls.type_id == "base":
            raise ValueError("Connector must define a unique type_id")
        self._types[cls.type_id] = cls

    def load_plugins(self, directory: Path) -> list[str]:
        loaded: list[str] = []
        directory.mkdir(parents=True, exist_ok=True)
        _LOG.info("Scanning connector plugins: directory=%s", directory.resolve())
        for path in sorted(directory.glob("*.py")):
            if path.name.startswith("_"):
                continue
            try:
                spec = importlib.util.spec_from_file_location(f"broker_explorer_plugin_{path.stem}", path)
                if not spec or not spec.loader:
                    continue
                module = importlib.util.module_from_spec(spec)
                sys.modules[spec.name] = module
                spec.loader.exec_module(module)
                for _, obj in inspect.getmembers(module, inspect.isclass):
                    if obj is not BrokerConnector and issubclass(obj, BrokerConnector):
                        self.register(obj)
                        loaded.append(obj.type_id)
                        _LOG.info("Loaded connector plugin: file=%s type_id=%s", path.name, obj.type_id)
            except Exception:
                _LOG.exception("Connector plugin load failed: file=%s", path.name)
        _LOG.info("Connector plugin scan complete: loaded=%s", loaded)
        return loaded

    def get(self, type_id: str) -> BrokerConnector:
        if type_id not in self._types:
            raise KeyError(f"Unknown connector type: {type_id}")
        return self._types[type_id]()

    def all(self) -> list[Type[BrokerConnector]]:
        return list(self._types.values())
