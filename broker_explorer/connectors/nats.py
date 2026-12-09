from __future__ import annotations

import asyncio
import json
import logging
from ..base import BrokerConnector
from ..models import Resource, MessageRecord

_LOG = logging.getLogger("broker_explorer.connector.nats")


class NATSConnector(BrokerConnector):
    type_id = "nats"
    display_name = "NATS JetStream"
    description = "NATS subjects, JetStream streams and consumers."

    @classmethod
    def default_config(cls):
        return {"servers": "nats://localhost:4222", "domain": "", "name": "broker-explorer", "timeout": 10,
                "tls": False, "tls_ca": "", "token_auth": False, "username": ""}

    @classmethod
    def settings_schema(cls):
        return {
            "Properties": [
                {"key": "servers", "label": "Servers (comma separated)", "type": "text", "required": True},
                {"key": "name", "label": "Client Name", "type": "text"},
                {"key": "domain", "label": "JetStream Domain", "type": "text"},
                {"key": "username", "label": "Username", "type": "text"},
                {"key": "password", "label": "Password", "type": "secret"},
                {"key": "token", "label": "Auth Token", "type": "secret"},
            ],
            "Security": [
                {"key": "token_auth", "label": "Use Token Authentication", "type": "bool"},
                {"key": "tls", "label": "Use TLS", "type": "bool"},
                {"key": "tls_ca", "label": "CA Certificate", "type": "file"},
                {"key": "client_cert", "label": "Client Certificate", "type": "file"},
                {"key": "client_key", "label": "Client Key", "type": "file"},
                {"key": "nkey_seed", "label": "NKey Seed File", "type": "file"},
            ],
            "Advanced": [{"key": "timeout", "label": "Timeout (sec)", "type": "int"}],
        }

    def _run(self, coro):
        return asyncio.run(coro)

    async def _connect(self, config, secrets):
        try:
            import nats
        except ImportError:
            raise RuntimeError("NATS adapter dependency missing. Install: pip install nats-py")
        servers = [s.strip() for s in config.get("servers", "nats://localhost:4222").split(",") if s.strip()]
        kwargs = {"servers": servers, "name": config.get("name", "broker-explorer"), "connect_timeout": int(config.get("timeout", 10))}
        if config.get("username"):
            kwargs["user"] = config["username"]
        if secrets.get("password"):
            kwargs["password"] = secrets["password"]
        if config.get("token_auth") and secrets.get("token"):
            kwargs["token"] = secrets["token"]
        if config.get("tls"):
            import ssl
            ctx = ssl.create_default_context(cafile=config.get("tls_ca") or None)
            if config.get("client_cert"):
                ctx.load_cert_chain(config["client_cert"], config.get("client_key") or None)
            kwargs["tls"] = ctx
        return await nats.connect(**kwargs)

    def test_connection(self, config, secrets):
        async def task():
            nc = await self._connect(config, secrets)
            try:
                js = nc.jetstream()
                infos = await js.streams_info()
                return f"Connected to NATS; JetStream reports {len(infos)} stream(s)."
            finally:
                await nc.close()
        return self._run(task())

    def list_resources(self, config, secrets):
        async def task():
            nc = await self._connect(config, secrets)
            out = {"JetStream Streams": [], "Consumers": [], "Subjects": [], "Servers": []}
            try:
                js = nc.jetstream()
                try:
                    infos = await js.streams_info()
                except Exception:
                    _LOG.exception("Could not enumerate NATS JetStream streams")
                    infos = []
                for info in infos:
                    name = info.config.name
                    out["JetStream Streams"].append(Resource(name, "stream", {"subjects": list(info.config.subjects or []), "messages": info.state.messages, "bytes": info.state.bytes}))
                    try:
                        consumers = await js.consumers_info(name)
                        for c in consumers:
                            out["Consumers"].append(Resource(f"{name} / {c.name}", "nats_consumer", {"stream": name, "consumer": c.name, "ack_policy": str(c.config.ack_policy)}))
                    except Exception:
                        _LOG.exception("Could not enumerate NATS consumers: stream=%s", name)
                    for subject in (info.config.subjects or []):
                        out["Subjects"].append(Resource(subject, "subject", {"stream": name}))
                out["Servers"].append(Resource(", ".join(nc.connected_servers), "server"))
                return out
            finally:
                await nc.close()
        return self._run(task())

    def retrieve_messages(self, config, secrets, resource, position="Newest", offset=None, limit=100):
        async def task():
            nc = await self._connect(config, secrets)
            rows = []
            try:
                js = nc.jetstream()
                # The UI accepts stream names. For a subject, resolve the owning stream if possible.
                stream = resource
                try:
                    info = await js.stream_info(stream)
                except Exception:
                    infos = await js.streams_info()
                    matches = [i.config.name for i in infos if resource in (i.config.subjects or [])]
                    if not matches: raise RuntimeError(f"No JetStream stream found for '{resource}'.")
                    stream = matches[0]
                from nats.js.api import DeliverPolicy, ConsumerConfig, AckPolicy
                policy = DeliverPolicy.ALL if position == "Oldest" else DeliverPolicy.NEW
                if position == "Specific Offset": policy = DeliverPolicy.BY_START_SEQUENCE
                cfg = ConsumerConfig(deliver_policy=policy, opt_start_seq=int(offset or 1) if position == "Specific Offset" else None,
                                     ack_policy=AckPolicy.NONE)
                stream_info = await js.stream_info(stream)
                subject_filter = (stream_info.config.subjects or [">"])[0]
                sub = await js.subscribe(subject_filter, stream=stream, config=cfg, manual_ack=False)
                try:
                    for _ in range(max(1, int(limit))):
                        try: msg = await sub.next_msg(timeout=1.0)
                        except Exception: break
                        try:
                            value = msg.data.decode("utf-8")
                            try: value = json.loads(value)
                            except Exception: pass
                        except Exception: value = repr(msg.data)
                        md = msg.metadata
                        seq = getattr(getattr(md, "sequence", None), "stream", "")
                        ts = getattr(md, "timestamp", "")
                        rows.append(MessageRecord(position=str(seq), partition="", key="", value=value,
                            timestamp=str(ts), headers=dict(msg.headers or {}), raw={"subject": msg.subject, "stream": stream, "sequence": seq}))
                finally:
                    await sub.unsubscribe()
                return rows
            finally:
                await nc.close()
        return self._run(task())

    def publish_message(self, config, secrets, resource, key, value, headers=None, partition=None):
        async def task():
            nc = await self._connect(config, secrets)
            try:
                js = nc.jetstream()
                subject = resource
                try:
                    stream_info = await js.stream_info(resource)
                    subjects = stream_info.config.subjects or []
                    if subjects: subject = subjects[0]
                except Exception:
                    _LOG.debug("NATS resource %s was not a stream name; treating it as a subject", resource, exc_info=True)
                payload = value if isinstance(value, bytes) else (json.dumps(value, ensure_ascii=False).encode() if isinstance(value, (dict, list)) else str(value).encode())
                ack = await js.publish(subject, payload, headers={str(k): str(v) for k, v in (headers or {}).items()} or None)
                return f"Published to {subject}; stream sequence={ack.seq}."
            finally:
                await nc.close()
        return self._run(task())


    def get_consumer_properties(self, config, secrets, group):
        async def task():
            nc = await self._connect(config, secrets)
            try:
                if " / " not in group: return {"Consumer": group}
                stream, consumer = group.split(" / ", 1)
                info = await nc.jetstream().consumer_info(stream, consumer)
                return {"Consumer": consumer, "Stream": stream,
                        "Delivered": str(getattr(getattr(info, "delivered", None), "consumer_seq", "")),
                        "Ack Floor": str(getattr(getattr(info, "ack_floor", None), "consumer_seq", "")),
                        "Pending": str(getattr(info, "num_pending", "")),
                        "Redelivered": str(getattr(info, "num_redelivered", ""))}
            finally: await nc.close()
        return self._run(task())

    def get_resource_config(self, config, secrets, resource):
        async def task():
            nc = await self._connect(config, secrets)
            try:
                info = await nc.jetstream().stream_info(resource)
                cfg = info.config
                values = []
                for key in ("name", "subjects", "retention", "max_consumers", "max_msgs", "max_bytes", "max_age", "storage", "replicas", "discard"):
                    value = getattr(cfg, key, None)
                    if value is not None: values.append((key, str(value)))
                values.append(("messages", str(info.state.messages)))
                values.append(("bytes", str(info.state.bytes)))
                return values
            finally: await nc.close()
        return self._run(task())
