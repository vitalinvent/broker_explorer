from __future__ import annotations

import json
import time
from typing import Any
from ..base import BrokerConnector
from ..models import Resource, MessageRecord


class RabbitMQConnector(BrokerConnector):
    type_id = "rabbitmq"
    display_name = "RabbitMQ"
    description = "RabbitMQ queues and exchanges via AMQP; queue discovery via Management HTTP API."

    @classmethod
    def default_config(cls):
        return {"host": "localhost", "port": 5672, "virtual_host": "/", "username": "guest",
                "management_url": "http://localhost:15672", "heartbeat": 30, "timeout": 10,
                "tls": False, "exchange": "", "routing_key": ""}

    @classmethod
    def settings_schema(cls):
        return {
            "Properties": [
                {"key": "host", "label": "Host", "type": "text", "required": True},
                {"key": "port", "label": "AMQP Port", "type": "int"},
                {"key": "virtual_host", "label": "Virtual Host", "type": "text"},
                {"key": "username", "label": "Username", "type": "text"},
                {"key": "management_url", "label": "Management API URL", "type": "text"},
                {"key": "exchange", "label": "Default Exchange", "type": "text"},
                {"key": "routing_key", "label": "Default Routing Key", "type": "text"},
            ],
            "Security": [
                {"key": "password", "label": "Password", "type": "secret"},
                {"key": "tls", "label": "Use TLS", "type": "bool"},
                {"key": "ca_file", "label": "CA Certificate", "type": "file"},
                {"key": "client_cert", "label": "Client Certificate", "type": "file"},
                {"key": "client_key", "label": "Client Key", "type": "file"},
            ],
            "Advanced": [
                {"key": "heartbeat", "label": "Heartbeat (sec)", "type": "int"},
                {"key": "timeout", "label": "Timeout (sec)", "type": "int"},
            ],
        }

    def _params(self, config, secrets):
        try:
            import pika
        except ImportError:
            raise RuntimeError("RabbitMQ adapter dependency missing. Install: pip install pika")
        creds = pika.PlainCredentials(config.get("username", "guest"), secrets.get("password", "guest"))
        ssl_options = None
        if config.get("tls"):
            import ssl
            ctx = ssl.create_default_context(cafile=config.get("ca_file") or None)
            if config.get("client_cert"):
                ctx.load_cert_chain(config["client_cert"], config.get("client_key") or None)
            ssl_options = pika.SSLOptions(ctx, config.get("host", "localhost"))
        return pika.ConnectionParameters(host=config.get("host", "localhost"), port=int(config.get("port", 5672)),
            virtual_host=config.get("virtual_host", "/"), credentials=creds, ssl_options=ssl_options,
            heartbeat=int(config.get("heartbeat", 30)), socket_timeout=int(config.get("timeout", 10)))

    def test_connection(self, config, secrets):
        import pika
        conn = pika.BlockingConnection(self._params(config, secrets))
        try:
            conn.channel()
            return f"Connected to RabbitMQ at {config.get('host')}:{config.get('port', 5672)}."
        finally:
            conn.close()

    def list_resources(self, config, secrets):
        out = {"Queues": [], "Exchanges": [], "Consumers": [], "Bindings": []}
        base = str(config.get("management_url", "")).rstrip("/")
        if base:
            try:
                import requests
                auth = (config.get("username", "guest"), secrets.get("password", "guest"))
                r = requests.get(base + "/api/queues", auth=auth, timeout=int(config.get("timeout", 10)))
                r.raise_for_status()
                for q in r.json():
                    out["Queues"].append(Resource(q.get("name", ""), "queue", {"messages": q.get("messages", 0), "consumers": q.get("consumers", 0), "vhost": q.get("vhost", "/")}))
                r = requests.get(base + "/api/exchanges", auth=auth, timeout=int(config.get("timeout", 10)))
                r.raise_for_status()
                for e in r.json():
                    if not e.get("name"): continue
                    out["Exchanges"].append(Resource(e.get("name", ""), "exchange", {"type": e.get("type"), "durable": e.get("durable")}))
            except Exception as exc:
                # AMQP remains useful even when the management plugin is not enabled.
                out["Queues"].append(Resource("Management API unavailable", "info", {"error": str(exc)}))
        else:
            out["Queues"].append(Resource("Set Management API URL to browse queues", "info"))
        return out

    def retrieve_messages(self, config, secrets, resource, position="Newest", offset=None, limit=100):
        import pika
        conn = pika.BlockingConnection(self._params(config, secrets))
        rows = []
        try:
            ch = conn.channel()
            # basic_get is non-destructive here: requeue the delivery immediately after reading.
            for _ in range(max(1, int(limit))):
                method, props, body = ch.basic_get(queue=resource, auto_ack=False)
                if method is None: break
                headers = props.headers or {}
                rows.append(MessageRecord(position=str(method.delivery_tag), partition="", key=props.correlation_id or "",
                    value=self._decode(body), timestamp=props.timestamp or "", headers=headers,
                    raw={"delivery_tag": method.delivery_tag, "redelivered": method.redelivered, "exchange": method.exchange, "routing_key": method.routing_key}))
                ch.basic_nack(method.delivery_tag, requeue=True)
            return rows
        finally:
            conn.close()

    @staticmethod
    def _decode(body):
        try:
            text = body.decode("utf-8")
            try: return json.loads(text)
            except Exception: return text
        except Exception: return repr(body)

    def publish_message(self, config, secrets, resource, key, value, headers=None, partition=None):
        import pika
        conn = pika.BlockingConnection(self._params(config, secrets))
        try:
            ch = conn.channel()
            body = value if isinstance(value, bytes) else (json.dumps(value, ensure_ascii=False).encode() if isinstance(value, (dict, list)) else str(value).encode())
            props = pika.BasicProperties(headers=headers or {}, correlation_id=str(key) if key is not None else None,
                                         content_type="application/json" if isinstance(value, (dict, list)) else "text/plain")
            if resource.startswith("exchange::"):
                exchange = resource.split("::", 1)[1]
                routing = config.get("routing_key", "")
            else:
                exchange = config.get("exchange", "")
                routing = resource if resource else config.get("routing_key", "")
            ch.basic_publish(exchange=exchange, routing_key=routing, body=body, properties=props, mandatory=False)
            return f"Published to exchange '{exchange}', routing key '{routing}'."
        finally:
            conn.close()
