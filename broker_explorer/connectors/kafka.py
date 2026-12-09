from __future__ import annotations

import json
import logging
from typing import Any
from ..base import BrokerConnector
from ..models import Resource, MessageRecord


_LOG = logging.getLogger("broker_explorer.connector.kafka")


def _decode(value: Any) -> Any:
    if value is None:
        return None
    try:
        text = value.decode("utf-8") if isinstance(value, bytes) else str(value)
        try:
            return json.loads(text)
        except Exception:
            return text
    except Exception:
        return repr(value)


class KafkaConnector(BrokerConnector):
    type_id = "kafka"
    display_name = "Apache Kafka"
    description = "Kafka topics, partitions, consumer groups, offsets and topic configuration."

    @classmethod
    def default_config(cls):
        return {
            "bootstrap_servers": "localhost:9092", "client_id": "broker-explorer", "cluster_version": "",
            "security_protocol": "PLAINTEXT", "sasl_mechanism": "PLAIN",
            "ssl_cafile": "", "ssl_certfile": "", "ssl_keyfile": "",
            "schema_registry_url": "", "kafka_connect_url": "", "ksqldb_url": "",
            "zookeeper_host": "", "zookeeper_port": 2181, "zookeeper_chroot": "/",
            "timeout": 10,
        }

    @classmethod
    def settings_schema(cls):
        return {
            "Properties": [
                {"key": "bootstrap_servers", "label": "Bootstrap Servers", "type": "text", "placeholder": "broker1:9092,broker2:9092", "required": True},
                {"key": "client_id", "label": "Client ID", "type": "text"},
                {"key": "cluster_version", "label": "Kafka Cluster Version (informational)", "type": "text"},
                {"key": "schema_registry_url", "label": "Schema Registry URL", "type": "text"},
                {"key": "schema_registry_username", "label": "Schema Registry Username", "type": "text"},
                {"key": "schema_registry_password", "label": "Schema Registry Password", "type": "secret"},
                {"key": "kafka_connect_url", "label": "Kafka Connect URL", "type": "text"},
                {"key": "kafka_connect_username", "label": "Kafka Connect Username", "type": "text"},
                {"key": "kafka_connect_password", "label": "Kafka Connect Password", "type": "secret"},
                {"key": "ksqldb_url", "label": "ksqlDB URL", "type": "text"},
                {"key": "zookeeper_host", "label": "ZooKeeper Host (legacy)", "type": "text"},
                {"key": "zookeeper_port", "label": "ZooKeeper Port", "type": "int"},
                {"key": "zookeeper_chroot", "label": "ZooKeeper Chroot", "type": "text"},
            ],
            "Security": [
                {"key": "security_protocol", "label": "Security Protocol", "type": "choice", "choices": ["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"]},
                {"key": "ssl_cafile", "label": "CA / Truststore PEM", "type": "file"},
                {"key": "ssl_certfile", "label": "Client Certificate PEM", "type": "file"},
                {"key": "ssl_keyfile", "label": "Client Key PEM", "type": "file"},
                {"key": "ssl_keystore_location", "label": "Keystore Location (Java clients only)", "type": "file"},
                {"key": "ssl_keystore_password", "label": "Keystore Password (Java clients only)", "type": "secret"},
                {"key": "ssl_truststore_location", "label": "Truststore Location (Java clients only)", "type": "file"},
                {"key": "ssl_truststore_password", "label": "Truststore Password (Java clients only)", "type": "secret"},
            ],
            "SASL": [
                {"key": "sasl_mechanism", "label": "SASL Mechanism", "type": "choice", "choices": ["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512", "GSSAPI", "OAUTHBEARER", "AWS_MSK_IAM"]},
                {"key": "username", "label": "Username", "type": "secret_text"},
                {"key": "password", "label": "Password", "type": "secret"},
                {"key": "jaas_config", "label": "JAAS Config (session-only; informational for Python client)", "type": "secret"},
            ],
            "Advanced": [
                {"key": "timeout", "label": "Request Timeout (sec)", "type": "int"},
                {"key": "additional_properties", "label": "Additional Properties (key=value per line)", "type": "multiline"},
            ],
        }

    def _client_options(self, config, secrets):
        opts = {"bootstrap_servers": [x.strip() for x in config.get("bootstrap_servers", "localhost:9092").split(",") if x.strip()],
                "client_id": config.get("client_id", "broker-explorer"),
                "request_timeout_ms": int(config.get("timeout", 10)) * 1000}
        protocol = config.get("security_protocol", "PLAINTEXT")
        opts["security_protocol"] = protocol
        if protocol in ("SSL", "SASL_SSL"):
            for k, arg in (("ssl_cafile", "ssl_cafile"), ("ssl_certfile", "ssl_certfile"), ("ssl_keyfile", "ssl_keyfile")):
                if config.get(k): opts[arg] = config[k]
        if protocol.startswith("SASL"):
            opts["sasl_mechanism"] = config.get("sasl_mechanism", "PLAIN")
            if secrets.get("username"): opts["sasl_plain_username"] = secrets["username"]
            if secrets.get("password"): opts["sasl_plain_password"] = secrets["password"]
        for line in str(config.get("additional_properties", "")).splitlines():
            if "=" in line:
                k, v = line.split("=", 1)
                opts[k.strip()] = v.strip()
        return opts

    def test_connection(self, config, secrets):
        try:
            from kafka import KafkaConsumer
        except ImportError as exc:
            raise RuntimeError("Kafka adapter dependency missing. Install: pip install kafka-python") from exc
        opts = self._client_options(config, secrets)
        _LOG.debug("Creating Kafka metadata consumer: bootstrap_servers=%s client_id=%s security_protocol=%s timeout_ms=%s",
                   opts.get("bootstrap_servers"), opts.get("client_id"), opts.get("security_protocol"), opts.get("request_timeout_ms"))
        consumer = KafkaConsumer(**opts)
        try:
            _LOG.debug("Requesting Kafka topic metadata")
            topics = sorted(consumer.topics())
            return f"Connected to Kafka; metadata available, {len(topics)} topic(s)."
        finally:
            consumer.close()

    def list_resources(self, config, secrets):
        try:
            from kafka import KafkaConsumer, KafkaAdminClient, TopicPartition
        except ImportError:
            raise RuntimeError("Kafka adapter dependency missing. Install: pip install kafka-python")
        opts = self._client_options(config, secrets)
        consumer = KafkaConsumer(**opts)
        out = {"Brokers": [], "Topics": [], "Consumers": [], "Schema Registry": [], "Kafka Connect": [], "ksqlDB": [], "ACLs / Quotas": []}
        try:
            topics = sorted(consumer.topics())
            for topic in topics:
                parts = sorted(consumer.partitions_for_topic(topic) or [])
                replication_factors = []
                out_of_sync = 0
                topic_partitions = [TopicPartition(topic, part) for part in parts]
                for tp in topic_partitions:
                    try:
                        replicas = consumer._client.cluster.replicas_for_partition(tp) or []
                        isr = consumer._client.cluster.isr_for_partition(tp) or []
                        if replicas: replication_factors.append(len(replicas))
                        out_of_sync += max(0, len(replicas) - len(isr))
                    except Exception:
                        _LOG.exception("Could not read replica/ISR metadata: topic=%s partition=%s", topic, tp.partition)
                details = {"partitions": parts, "partition_count": len(parts), "out_of_sync_replicas": out_of_sync}
                if replication_factors: details["replication_factor"] = max(replication_factors)
                # Approximate retained record count from broker offsets. This is metadata-only
                # and runs once during the topic-list refresh, not on every tree repaint.
                try:
                    if topic_partitions:
                        beginning = consumer.beginning_offsets(topic_partitions)
                        ending = consumer.end_offsets(topic_partitions)
                        details["message_count"] = sum(max(0, ending.get(tp, 0) - beginning.get(tp, 0)) for tp in topic_partitions)
                except Exception:
                    _LOG.exception("Could not calculate retained message count: topic=%s", topic)
                _LOG.debug("Kafka topic metadata: topic=%s details=%s", topic, details)
                out["Topics"].append(Resource(topic, "topic", details))
            try:
                cluster = consumer._client.cluster
                brokers = cluster.brokers()
                controller = getattr(cluster, "controller", None)
                for broker in brokers:
                    node_id = getattr(broker, "nodeId", getattr(broker, "node_id", ""))
                    details = {"node_id": node_id, "host": getattr(broker, "host", ""),
                               "port": getattr(broker, "port", ""), "rack": getattr(broker, "rack", ""),
                               "controller": node_id == controller}
                    out["Brokers"].append(Resource(f"Broker {node_id}", "broker", details))
            except Exception:
                _LOG.exception("Could not enumerate Kafka brokers/controller metadata")
        finally:
            consumer.close()
        try:
            admin = KafkaAdminClient(**opts)
            try:
                for item in admin.list_consumer_groups():
                    # kafka-python returns (group_id, protocol_type) tuples.
                    if isinstance(item, (tuple, list)):
                        gid = item[0]
                    else:
                        gid = getattr(item, "group_id", None) or getattr(item, "group", None) or str(item)
                    out["Consumers"].append(Resource(str(gid), "consumer_group"))
            finally:
                admin.close()
        except Exception:
            _LOG.exception("Could not enumerate Kafka consumer groups")
        try:
            import requests
            from urllib.parse import quote
            registry_url = str(config.get("schema_registry_url", "")).rstrip("/")
            if registry_url:
                auth = None
                if config.get("schema_registry_username"):
                    auth = (config["schema_registry_username"], secrets.get("schema_registry_password", ""))
                response = requests.get(registry_url + "/subjects", auth=auth, timeout=int(config.get("timeout", 10)))
                response.raise_for_status()
                for subject in response.json():
                    versions = []
                    try:
                        vr = requests.get(f"{registry_url}/subjects/{quote(subject, safe='')}/versions", auth=auth, timeout=int(config.get("timeout", 10)))
                        vr.raise_for_status(); versions = vr.json()
                    except Exception:
                        _LOG.exception("Could not load Schema Registry versions: subject=%s", subject)
                    out["Schema Registry"].append(Resource(str(subject), "schema_subject", {"versions": versions, "url": registry_url}))
            connect_url = str(config.get("kafka_connect_url", "")).rstrip("/")
            if connect_url:
                auth = None
                if config.get("kafka_connect_username"):
                    auth = (config["kafka_connect_username"], secrets.get("kafka_connect_password", ""))
                response = requests.get(connect_url + "/connectors", params={"expand": "status"}, auth=auth, timeout=int(config.get("timeout", 10)))
                response.raise_for_status()
                raw = response.json()
                if isinstance(raw, dict):
                    for connector_name, info in raw.items():
                        status = info.get("status", {}) if isinstance(info, dict) else {}
                        out["Kafka Connect"].append(Resource(str(connector_name), "connect_connector", status))
                else:
                    for connector_name in raw:
                        out["Kafka Connect"].append(Resource(str(connector_name), "connect_connector"))
        except Exception as exc:
            # Broker metadata remains accessible if optional REST endpoints are down.
            _LOG.warning("Optional Kafka REST metadata lookup failed: %s", exc, exc_info=True)
            if config.get("schema_registry_url"):
                out["Schema Registry"].append(Resource("REST endpoint unavailable", "info", {"error": str(exc)}))
            if config.get("kafka_connect_url"):
                out["Kafka Connect"].append(Resource("REST endpoint unavailable", "info", {"error": str(exc)}))
        if config.get("ksqldb_url"):
            out["ksqlDB"].append(Resource(config["ksqldb_url"], "service", {"url": config["ksqldb_url"], "note": "ksqlDB REST browser not implemented yet"}))
        return out

    def retrieve_messages(self, config, secrets, resource, position="Newest", offset=None, limit=100):
        try:
            from kafka import KafkaConsumer, TopicPartition
        except ImportError:
            raise RuntimeError("Install kafka-python to use Kafka.")
        topic, only_partition = resource, None
        if "::" in resource:
            topic, part = resource.rsplit("::", 1)
            if part.isdigit(): only_partition = int(part)
        _LOG.debug("Creating Kafka message reader: topic=%s partition=%s position=%s offset=%s limit=%s",
                   topic, only_partition, position, offset, limit)
        consumer = KafkaConsumer(**self._client_options(config, secrets), enable_auto_commit=False,
                                 consumer_timeout_ms=max(1000, int(config.get("timeout", 10)) * 1000))
        records = []
        try:
            partitions = [only_partition] if only_partition is not None else sorted(consumer.partitions_for_topic(topic) or [])
            tps = [TopicPartition(topic, p) for p in partitions]
            if not tps: return []
            consumer.assign(tps)
            if position == "Oldest":
                consumer.seek_to_beginning(*tps)
            elif position == "Specific Offset":
                for tp in tps: consumer.seek(tp, int(offset or 0))
            elif position == "Timestamp":
                from datetime import datetime, timezone
                ts = int(offset or 0)
                found = consumer.offsets_for_times({tp: ts for tp in tps})
                for tp in tps:
                    item = found.get(tp)
                    if item and item.offset is not None: consumer.seek(tp, item.offset)
                    else: consumer.seek_to_end(tp)
            else:
                ends = consumer.end_offsets(tps)
                starts = consumer.beginning_offsets(tps)
                for tp in tps:
                    consumer.seek(tp, max(starts[tp], ends[tp] - max(1, limit)))
            remaining = max(1, int(limit))
            idle = 0
            while remaining > 0 and idle < 3:
                polled = consumer.poll(timeout_ms=500, max_records=remaining)
                if not polled:
                    idle += 1
                    continue
                idle = 0
                for tp, msgs in polled.items():
                    for m in msgs:
                        records.append(MessageRecord(position=str(m.offset), partition=str(m.partition),
                            key=_decode(m.key), value=_decode(m.value), timestamp=m.timestamp,
                            headers={k: _decode(v) for k, v in (m.headers or [])},
                            raw={"topic": m.topic, "offset": m.offset, "partition": m.partition}))
                        remaining -= 1
                        if remaining <= 0: break
            _LOG.debug("Kafka read completed: topic=%s records=%d", topic, len(records))
            return records
        finally:
            consumer.close()

    def publish_message(self, config, secrets, resource, key, value, headers=None, partition=None):
        try:
            from kafka import KafkaProducer
        except ImportError:
            raise RuntimeError("Install kafka-python to use Kafka.")
        import json
        opts = self._client_options(config, secrets)
        if "::" in resource:
            resource, part = resource.rsplit("::", 1)
            if part.isdigit() and partition is None: partition = int(part)
        producer = KafkaProducer(**opts, key_serializer=lambda x: None if x is None else (x if isinstance(x, bytes) else str(x).encode()),
                                 value_serializer=lambda x: x if isinstance(x, bytes) else (json.dumps(x, ensure_ascii=False).encode() if isinstance(x, (dict, list)) else str(x).encode()),
                                 max_block_ms=int(config.get("timeout", 10)) * 1000)
        try:
            kafka_headers = [(str(k), str(v).encode("utf-8")) for k, v in (headers or {}).items()]
            future = producer.send(resource, key=key, value=value, headers=kafka_headers, partition=partition)
            meta = future.get(timeout=int(config.get("timeout", 10)) + 5)
            return f"Message published: partition={meta.partition}, offset={meta.offset}"
        finally:
            producer.flush(); producer.close()


    def list_consumer_details(self, config, secrets, group):
        try:
            from kafka import KafkaAdminClient
        except ImportError:
            raise RuntimeError("Install kafka-python to use Kafka.")
        admin = KafkaAdminClient(**self._client_options(config, secrets))
        try:
            result = []
            try:
                descriptions = admin.describe_consumer_groups([group])
                if isinstance(descriptions, dict): descriptions = descriptions.values()
                # Consumer state and protocol are exposed separately in get_consumer_properties().
                for _desc in descriptions:
                    pass
            except Exception:
                _LOG.exception("Could not describe Kafka consumer group: group=%s", group)
            try:
                offsets = admin.list_consumer_group_offsets(group)
                from kafka import KafkaConsumer
                consumer = KafkaConsumer(**self._client_options(config, secrets), enable_auto_commit=False)
                try:
                    tps = list(offsets.keys())
                    starts = consumer.beginning_offsets(tps) if tps else {}
                    ends = consumer.end_offsets(tps) if tps else {}
                    for tp, metadata in offsets.items():
                        committed = getattr(metadata, "offset", metadata)
                        start = starts.get(tp, "")
                        end = ends.get(tp, "")
                        lag = max(0, end - committed) if isinstance(end, int) and isinstance(committed, int) and committed >= 0 else ""
                        result.append({"Topic": tp.topic, "Partition": tp.partition, "Start Offset": start,
                                       "End Offset": end, "Consumer Offset": committed, "Lag": lag})
                finally:
                    consumer.close()
            except Exception:
                _LOG.exception("Could not load Kafka consumer group offsets: group=%s", group)
            return result
        finally:
            admin.close()

    def get_consumer_properties(self, config, secrets, group):
        try:
            from kafka import KafkaAdminClient
        except ImportError:
            raise RuntimeError("Install kafka-python to use Kafka.")
        admin = KafkaAdminClient(**self._client_options(config, secrets))
        try:
            descriptions = admin.describe_consumer_groups([group])
            if isinstance(descriptions, dict): descriptions = descriptions.values()
            desc = next(iter(descriptions), None)
            if desc is None: return {"Group ID": group}
            coordinator = getattr(desc, "coordinator", None)
            return {"Group ID": group, "Status": getattr(desc, "state", ""),
                    "Protocol Type": getattr(desc, "protocol_type", ""),
                    "Protocol": getattr(desc, "protocol", ""),
                    "Coordinator": getattr(coordinator, "id", coordinator if coordinator is not None else "")}
        finally:
            admin.close()

    def get_resource_config(self, config, secrets, resource):
        try:
            from kafka import KafkaAdminClient
            from kafka.admin.config_resource import ConfigResource, ConfigResourceType
        except ImportError:
            raise RuntimeError("Install kafka-python to use Kafka.")
        admin = KafkaAdminClient(**self._client_options(config, secrets))
        try:
            topic = resource.split("::", 1)[0]
            item = ConfigResource(ConfigResourceType.TOPIC, topic)
            result = admin.describe_configs([item])
            values = {}
            if isinstance(result, dict):
                values = result.get(item, result.get(resource, result.get(topic, {})))
            rows = []
            for key, entry in values.items():
                value = getattr(entry, "value", entry)
                rows.append((str(key), "" if value is None else str(value)))
            return rows
        finally:
            admin.close()

    def update_resource_config(self, config, secrets, resource, values):
        try:
            from kafka import KafkaAdminClient
            from kafka.admin.config_resource import ConfigResource, ConfigResourceType
        except ImportError:
            raise RuntimeError("Install kafka-python to use Kafka.")
        admin = KafkaAdminClient(**self._client_options(config, secrets))
        try:
            topic = resource.split("::", 1)[0]
            item = ConfigResource(ConfigResourceType.TOPIC, topic, configs=values)
            result = admin.alter_configs([item])
            return f"Topic configuration update submitted: {result}"
        finally:
            admin.close()

    def move_consumer_offset(self, config, secrets, group, topic, partition, offset):
        try:
            from kafka import KafkaAdminClient, TopicPartition
            from kafka.structs import OffsetAndMetadata
        except ImportError:
            raise RuntimeError("Install kafka-python to use Kafka.")
        admin = KafkaAdminClient(**self._client_options(config, secrets))
        try:
            tp = TopicPartition(topic, int(partition))
            if str(offset).lower() == "beginning":
                from kafka import KafkaConsumer
                consumer = KafkaConsumer(**self._client_options(config, secrets), enable_auto_commit=False)
                try: target_offset = consumer.beginning_offsets([tp])[tp]
                finally: consumer.close()
            elif str(offset).lower() == "end":
                from kafka import KafkaConsumer
                consumer = KafkaConsumer(**self._client_options(config, secrets), enable_auto_commit=False)
                try: target_offset = consumer.end_offsets([tp])[tp]
                finally: consumer.close()
            else:
                target_offset = int(offset)
            offset_map = {tp: OffsetAndMetadata(int(target_offset), "")}
            if hasattr(admin, "alter_group_offsets"):
                admin.alter_group_offsets(group, offset_map)
            elif hasattr(admin, "alter_consumer_group_offsets"):
                admin.alter_consumer_group_offsets(group, offset_map)
            else:
                raise NotImplementedError("Installed Kafka admin client does not expose an offset alteration API.")
            return f"Updated {group}: {topic}[{partition}] -> {target_offset}. Note: the consumer group must be inactive/empty."
        finally:
            admin.close()
