from __future__ import annotations

import json
import logging
from datetime import datetime
from ..base import BrokerConnector
from ..models import Resource, MessageRecord

_LOG = logging.getLogger("broker_explorer.connector.redis_streams")


class RedisStreamsConnector(BrokerConnector):
    type_id = "redis_streams"
    display_name = "Redis Streams"
    description = "Redis streams, consumer groups and stream entries."

    @classmethod
    def default_config(cls):
        return {"host": "localhost", "port": 6379, "db": 0, "username": "", "decode_responses": False,
                "ssl": False, "socket_timeout": 10, "key_pattern": "*", "max_scan": 1000}

    @classmethod
    def settings_schema(cls):
        return {
            "Properties": [
                {"key": "host", "label": "Host", "type": "text", "required": True},
                {"key": "port", "label": "Port", "type": "int"},
                {"key": "db", "label": "Database", "type": "int"},
                {"key": "username", "label": "Username (ACL)", "type": "text"},
                {"key": "key_pattern", "label": "Stream Key Pattern", "type": "text"},
            ],
            "Security": [{"key": "password", "label": "Password", "type": "secret"},
                         {"key": "ssl", "label": "Use TLS", "type": "bool"},
                         {"key": "ca_certs", "label": "CA Certificate", "type": "file"}],
            "Advanced": [{"key": "socket_timeout", "label": "Socket Timeout (sec)", "type": "int"},
                         {"key": "max_scan", "label": "Maximum keys to inspect", "type": "int"}],
        }

    def _client(self, config, secrets):
        try:
            import redis
        except ImportError:
            raise RuntimeError("Redis adapter dependency missing. Install: pip install redis")
        return redis.Redis(host=config.get("host", "localhost"), port=int(config.get("port", 6379)),
            db=int(config.get("db", 0)), username=config.get("username") or None,
            password=secrets.get("password") or None, decode_responses=False,
            socket_timeout=int(config.get("socket_timeout", 10)), ssl=bool(config.get("ssl", False)),
            ssl_ca_certs=config.get("ca_certs") or None)

    @staticmethod
    def _text(value):
        if isinstance(value, bytes):
            try: return value.decode("utf-8")
            except Exception: return value.hex()
        return str(value)

    def test_connection(self, config, secrets):
        client = self._client(config, secrets)
        try:
            return f"Connected to Redis {self._text(client.info('server').get(b'version', b'unknown'))}; PING={client.ping()}"
        finally: client.close()

    def list_resources(self, config, secrets):
        client = self._client(config, secrets)
        out = {"Streams": [], "Consumer Groups": [], "Redis Info": []}
        try:
            pattern = config.get("key_pattern", "*")
            count = 0
            for key in client.scan_iter(match=pattern, count=200):
                if count >= int(config.get("max_scan", 1000)): break
                count += 1
                try:
                    if client.type(key) == b"stream":
                        info = client.xinfo_stream(key)
                        name = self._text(key)
                        out["Streams"].append(Resource(name, "redis_stream", {"length": info.get(b'length', 0), "last_id": self._text(info.get(b'last-generated-id', b''))}))
                        try:
                            groups = client.xinfo_groups(key)
                            for group in groups:
                                out["Consumer Groups"].append(Resource(f"{name} / {self._text(group.get(b'name', b''))}", "redis_group",
                                    {"stream": name, "group": self._text(group.get(b'name', b'')), "consumers": group.get(b'consumers', 0), "pending": group.get(b'pending', 0)}))
                        except Exception:
                            _LOG.exception("Could not enumerate Redis Stream consumer groups: stream=%s", name)
                except Exception:
                    _LOG.exception("Could not inspect Redis key while listing stream resources: key=%s", self._text(key))
                    continue
            return out
        finally: client.close()

    def retrieve_messages(self, config, secrets, resource, position="Newest", offset=None, limit=100):
        client = self._client(config, secrets)
        try:
            if position == "Oldest": start, end = "-", "+"
            elif position == "Specific Offset": start, end = str(offset or "-") , "+"
            else: start, end = "-", "+"
            rows = client.xrange(resource, min=start, max=end, count=max(1, int(limit)))
            if position not in ("Oldest", "Specific Offset"):
                rows = rows[-max(1, int(limit)):]
            result = []
            for message_id, fields in rows:
                decoded = {self._text(k): self._text(v) for k, v in fields.items()}
                ts = self._text(message_id).split("-", 1)[0]
                result.append(MessageRecord(position=self._text(message_id), partition="0", key="", value=decoded,
                    timestamp=datetime.fromtimestamp(int(ts) / 1000).isoformat() if ts.isdigit() else "",
                    headers={}, raw={"id": self._text(message_id), "fields": decoded}))
            return result
        finally: client.close()

    def publish_message(self, config, secrets, resource, key, value, headers=None, partition=None):
        client = self._client(config, secrets)
        try:
            if isinstance(value, dict): fields = {str(k): json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else str(v) for k, v in value.items()}
            else: fields = {"value": value if isinstance(value, bytes) else str(value)}
            for k, v in (headers or {}).items(): fields[f"header:{k}"] = str(v)
            message_id = client.xadd(resource, fields)
            return f"Added Redis Stream entry {self._text(message_id)}."
        finally: client.close()

    def delete_messages(self, config, secrets, resource, records):
        client = self._client(config, secrets)
        try:
            ids = [r.position for r in records if r.position]
            if not ids: return "No stream entry IDs selected."
            count = client.xdel(resource, *ids)
            return f"Deleted {count} Redis Stream entr(y/ies)."
        finally: client.close()

    def get_resource_config(self, config, secrets, resource):
        client = self._client(config, secrets)
        try:
            info = client.xinfo_stream(resource)
            return [("length", str(info.get(b"length", ""))), ("last-generated-id", self._text(info.get(b"last-generated-id", b""))),
                    ("radix-tree-keys", str(info.get(b"radix-tree-keys", "")))]
        finally: client.close()


    def list_consumer_details(self, config, secrets, group):
        client = self._client(config, secrets)
        try:
            if " / " in group:
                stream, group_name = group.split(" / ", 1)
            else:
                stream, group_name = "", group
            if not stream:
                return []
            rows = []
            for info in client.xinfo_groups(stream):
                if self._text(info.get(b"name", b"")) == group_name:
                    last_id = self._text(info.get(b"last-delivered-id", b"0-0"))
                    rows.append({"Topic": stream, "Partition": "0", "Start Offset": "0-0",
                                 "End Offset": last_id, "Consumer Offset": last_id,
                                 "Lag": self._text(info.get(b"pending", b"0"))})
            return rows
        finally: client.close()

    def get_consumer_properties(self, config, secrets, group):
        client = self._client(config, secrets)
        try:
            if " / " not in group: return {"Group ID": group}
            stream, group_name = group.split(" / ", 1)
            for info in client.xinfo_groups(stream):
                if self._text(info.get(b"name", b"")) == group_name:
                    return {"Group ID": group_name, "Stream": stream,
                            "Consumers": self._text(info.get(b"consumers", b"0")),
                            "Pending": self._text(info.get(b"pending", b"0")),
                            "Last Delivered ID": self._text(info.get(b"last-delivered-id", b""))}
            return {"Group ID": group_name, "Stream": stream, "Status": "Not found"}
        finally: client.close()

    def move_consumer_offset(self, config, secrets, group, topic, partition, offset):
        client = self._client(config, secrets)
        try:
            cursor = "0-0" if str(offset).lower() == "beginning" else ("$" if str(offset).lower() == "end" else str(offset))
            client.xgroup_setid(topic, group.split(" / ", 1)[-1], cursor)
            return f"Updated Redis consumer group {group} cursor to {cursor}."
        finally: client.close()
