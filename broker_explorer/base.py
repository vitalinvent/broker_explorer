from __future__ import annotations

from abc import ABC, abstractmethod
from functools import wraps
import inspect
import logging
import time
from typing import Any
from .logging_setup import safe, safe_config
from .models import ConnectionProfile, Resource, MessageRecord


def _diagnostic_operation(method):
    """Add safe operation-level diagnostics to every built-in or plugin adapter."""
    operation = method.__name__
    @wraps(method)
    def wrapped(self, config, secrets, *args, **kwargs):
        logger = logging.getLogger(f"broker_explorer.connector.{getattr(self, 'type_id', 'unknown')}")
        try:
            bound = inspect.signature(method).bind(self, config, secrets, *args, **kwargs)
            bound.apply_defaults()
            values = bound.arguments
        except Exception:
            values = {"config": config, "secrets": secrets}

        details = {}
        for key in ("resource", "group", "topic", "partition", "offset", "position", "limit"):
            if key in values and values[key] is not None:
                details[key] = safe(values[key])
        if operation == "publish_message":
            value = values.get("value")
            details.update({
                "key_present": values.get("key") is not None,
                "value_type": type(value).__name__,
                "value_size": len(value) if isinstance(value, (str, bytes, bytearray, list, tuple, dict)) else None,
                "header_names": sorted((values.get("headers") or {}).keys())
                if isinstance(values.get("headers") or {}, dict) else [],
            })
        elif operation == "delete_messages":
            details["record_count"] = len(values.get("records") or [])
        elif operation == "update_resource_config":
            details["config_keys"] = sorted((values.get("values") or {}).keys())

        context = {
            "connector": getattr(self, "type_id", type(self).__name__),
            "operation": operation,
            "config": safe_config(config if isinstance(config, dict) else {}),
            "secret_keys": sorted((secrets or {}).keys()) if isinstance(secrets, dict) else [],
            "details": details,
        }
        started = time.monotonic()
        logger.info("Broker operation started: %s", context)
        try:
            result = method(self, config, secrets, *args, **kwargs)
            result_count = len(result) if isinstance(result, (list, tuple, dict)) else None
            logger.info("Broker operation succeeded: connector=%s operation=%s elapsed=%.3fs result_type=%s result_count=%s",
                        context["connector"], operation, time.monotonic() - started,
                        type(result).__name__, result_count)
            return result
        except BaseException:
            logger.exception("Broker operation FAILED: %s elapsed=%.3fs", context, time.monotonic() - started)
            raise
    wrapped.__broker_explorer_diagnostic__ = True
    return wrapped


class BrokerConnector(ABC):
    """Adapter contract. Add a connector by implementing this class.

    All methods are synchronous and are called from the GUI's worker pool.
    `config` contains non-secret profile values; `secrets` is session-only.
    """
    type_id = "base"
    display_name = "Base connector"
    description = ""

    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)
        instrument = {
            "test_connection", "list_resources", "retrieve_messages", "publish_message",
            "list_consumer_details", "get_consumer_properties", "get_resource_config",
            "update_resource_config", "delete_messages", "move_consumer_offset",
        }
        for name in instrument:
            method = cls.__dict__.get(name)
            if callable(method) and not getattr(method, "__broker_explorer_diagnostic__", False):
                setattr(cls, name, _diagnostic_operation(method))

    @classmethod
    def default_config(cls) -> dict[str, Any]:
        return {}

    @classmethod
    def settings_schema(cls) -> dict[str, list[dict[str, Any]]]:
        """Optional UI schema: tab -> field descriptors."""
        return {}

    @abstractmethod
    def test_connection(self, config: dict[str, Any], secrets: dict[str, Any]) -> str:
        """Connect and return a human-readable success description."""

    @abstractmethod
    def list_resources(self, config: dict[str, Any], secrets: dict[str, Any]) -> dict[str, list[Resource]]:
        """Return resource groups suitable for the left navigation tree."""

    @abstractmethod
    def retrieve_messages(
        self, config: dict[str, Any], secrets: dict[str, Any], resource: str,
        position: str = "Newest", offset: int | None = None, limit: int = 100,
    ) -> list[MessageRecord]:
        pass

    @abstractmethod
    def publish_message(
        self, config: dict[str, Any], secrets: dict[str, Any], resource: str,
        key: Any, value: Any, headers: dict[str, Any] | None = None,
        partition: int | None = None,
    ) -> str:
        pass

    def list_consumer_details(self, config: dict[str, Any], secrets: dict[str, Any], group: str) -> list[dict[str, Any]]:
        return []

    def get_consumer_properties(self, config: dict[str, Any], secrets: dict[str, Any], group: str) -> dict[str, Any]:
        return {"Group ID": group}

    def get_resource_config(self, config: dict[str, Any], secrets: dict[str, Any], resource: str) -> list[tuple[str, str]]:
        return []

    def update_resource_config(self, config: dict[str, Any], secrets: dict[str, Any], resource: str, values: dict[str, str]) -> str:
        raise NotImplementedError("This connector does not support editing resource configuration.")

    def delete_messages(self, config: dict[str, Any], secrets: dict[str, Any], resource: str, records: list[MessageRecord]) -> str:
        raise NotImplementedError("Deleting individual messages is not supported by this broker adapter.")

    def move_consumer_offset(self, config: dict[str, Any], secrets: dict[str, Any], group: str, topic: str, partition: int, offset: str | int) -> str:
        raise NotImplementedError("Manual consumer offset updates are not supported by this adapter.")

    def close(self) -> None:
        pass
