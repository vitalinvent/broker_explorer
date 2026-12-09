"""Copy this file to ../plugins/my_broker.py and implement the methods."""
from broker_explorer.base import BrokerConnector
from broker_explorer.models import Resource, MessageRecord


class ExampleConnector(BrokerConnector):
    type_id = "example_broker"  # Unique stable ID used in saved profiles.
    display_name = "Example Broker"
    description = "Demonstrates the adapter contract."

    @classmethod
    def default_config(cls):
        return {"endpoint": "127.0.0.1:1234", "timeout": 10}

    @classmethod
    def settings_schema(cls):
        return {
            "Properties": [
                {"key": "endpoint", "label": "Endpoint", "type": "text", "required": True},
                {"key": "timeout", "label": "Timeout (sec)", "type": "int"},
            ],
            "Security": [
                {"key": "username", "label": "Username", "type": "secret_text"},
                {"key": "password", "label": "Password", "type": "secret"},
            ],
        }

    def test_connection(self, config, secrets):
        # Connect, authenticate, then raise RuntimeError with a clear message on failure.
        return f"Connected to {config['endpoint']}"

    def list_resources(self, config, secrets):
        return {
            "Resources": [Resource("example-topic", "example_resource", {"size": 0})],
            "Consumers": [],
        }

    def retrieve_messages(self, config, secrets, resource, position="Newest", offset=None, limit=100):
        return [MessageRecord(position="1", key="demo", value={"message": "hello"}, headers={})]

    def publish_message(self, config, secrets, resource, key, value, headers=None, partition=None):
        return f"Published to {resource}"

    # Optional methods can also be implemented:
    # list_consumer_details(...)
    # get_resource_config(...)
    # update_resource_config(...)
    # delete_messages(...)
    # move_consumer_offset(...)
