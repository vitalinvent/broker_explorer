from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any
from .models import ConnectionProfile, Resource, MessageRecord


class BrokerConnector(ABC):
    """Adapter contract. Add a connector by implementing this class.

    All methods are synchronous and are called from the GUI's worker pool.
    `config` contains non-secret profile values; `secrets` is session-only.
    """
    type_id = "base"
    display_name = "Base connector"
    description = ""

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
