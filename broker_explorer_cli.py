from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from dataclasses import asdict, is_dataclass
from pathlib import Path
from typing import Any

from broker_explorer.config_store import ConfigStore
from broker_explorer.logging_setup import configure_logging, safe_config, safe
from broker_explorer.registry import ConnectorRegistry


def _app_root() -> Path:
    if getattr(sys, "frozen", False):
        return Path(sys.executable).resolve().parent
    return Path(__file__).resolve().parent


def _json_default(value: Any):
    if isinstance(value, bytes):
        return {"__bytes_hex__": value.hex()}
    if is_dataclass(value):
        return asdict(value)
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)


def _load_secrets() -> dict[str, Any]:
    """Credentials are supplied via environment variables, never command-line args."""
    secrets: dict[str, Any] = {}
    raw = os.environ.get("BE_SECRETS_JSON") or os.environ.get("BROKER_EXPLORER_SECRETS")
    if raw:
        try:
            parsed = json.loads(raw)
            if not isinstance(parsed, dict):
                raise ValueError("secrets JSON must be an object")
            secrets.update(parsed)
        except Exception as exc:
            raise ValueError(f"Invalid BE_SECRETS_JSON: {exc}") from exc
    env_map = {
        "BE_USERNAME": "username", "BE_PASSWORD": "password", "BE_TOKEN": "token",
        "BE_CLIENT_SECRET": "client_secret", "BE_SCHEMA_REGISTRY_PASSWORD": "schema_registry_password",
        "BE_KAFKA_CONNECT_PASSWORD": "kafka_connect_password",
    }
    for env_name, key in env_map.items():
        value = os.environ.get(env_name)
        if value is not None:
            secrets[key] = value
    return secrets


def _load_profile(args, store: ConfigStore):
    profiles = store.load_connections()
    profile = next((p for p in profiles if p.id == args.profile or p.name.casefold() == args.profile.casefold()), None)
    if profile is None:
        names = ", ".join(f"{p.name} ({p.id})" for p in profiles) or "none"
        raise ValueError(f"Connection profile not found: {args.profile}. Available profiles: {names}")
    config = dict(profile.config)
    if getattr(args, "config_file", None):
        raw = json.loads(Path(args.config_file).read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ValueError("--config-file must contain a JSON object")
        config.update(raw)
    secrets = _load_secrets()
    return profile, config, secrets


def _message_dict(record) -> dict[str, Any]:
    return {
        "partition": record.partition,
        "offset": record.position,
        "key": record.key,
        "value": record.value,
        "timestamp": record.timestamp,
        "headers": record.headers,
        "raw": record.raw,
    }


def _write_output(text: str, output_path: str | None, quiet: bool, append: bool = False) -> None:
    if not quiet:
        sys.stdout.write(text)
        if not text.endswith("\n"):
            sys.stdout.write("\n")
        sys.stdout.flush()
    if output_path:
        path = Path(output_path).expanduser().resolve()
        path.parent.mkdir(parents=True, exist_ok=True)
        mode = "a" if append else "w"
        with path.open(mode, encoding="utf-8", newline="\n") as stream:
            stream.write(text)
            if text and not text.endswith("\n"):
                stream.write("\n")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="broker_explorer_cli",
        description="Command-line automation client for Broker Explorer profiles.",
        epilog=(
            "Credentials are read from BE_SECRETS_JSON (JSON object) or BE_USERNAME / BE_PASSWORD / BE_TOKEN. "
            "Never put passwords directly on the command line."
        ),
    )
    parser.add_argument("-logenable", "--logenable", action="store_true", help="write detailed diagnostics to broker_explorer_log.txt")
    sub = parser.add_subparsers(dest="command", required=True)

    profiles = sub.add_parser("profiles", help="list saved connection profiles")
    profiles.add_argument("-logenable", "--logenable", action="store_true", default=argparse.SUPPRESS,
                          help="write diagnostics to broker_explorer_log.txt")
    profiles.add_argument("--json", action="store_true", help="print JSON")

    def common(p):
        p.add_argument("-logenable", "--logenable", action="store_true", default=argparse.SUPPRESS,
                       help="write diagnostics to broker_explorer_log.txt")
        p.add_argument("--profile", required=True, help="saved profile name or UUID")
        p.add_argument("--config-file", help="optional JSON object merged over the saved non-secret profile config")

    test = sub.add_parser("test", help="test broker connectivity")
    common(test)

    resources = sub.add_parser("resources", aliases=["list"], help="list topics, streams, queues and groups")
    common(resources)
    resources.add_argument("--output", help="also write JSON result to a file")
    resources.add_argument("--quiet", action="store_true", help="do not print to stdout")

    send = sub.add_parser("send", aliases=["publish"], help="publish one message")
    common(send)
    send.add_argument("--topic", "--resource", dest="resource", required=True, help="topic, queue, stream or subject")
    payload = send.add_mutually_exclusive_group(required=True)
    payload.add_argument("--value", help="message value; use '-' to read stdin")
    payload.add_argument("--value-file", help="read message value from a file")
    send.add_argument("--key", default=None, help="optional message key")
    send.add_argument("--partition", type=int, help="target partition where supported")
    send.add_argument("--header", action="append", default=[], metavar="NAME=VALUE", help="message header (repeatable)")
    send.add_argument("--json", action="store_true", help="parse --value / --value-file as JSON")

    consume = sub.add_parser("consume", aliases=["read"], help="read messages from a topic, queue or stream")
    common(consume)
    consume.add_argument("--topic", "--resource", dest="resource", required=True, help="topic, queue or stream name")
    consume.add_argument("--from", dest="position", choices=["oldest", "newest", "offset", "timestamp"], default="newest")
    consume.add_argument("--offset", help="numeric offset or timestamp in milliseconds, depending on --from")
    consume.add_argument("--limit", "--count", type=int, default=100, help="maximum number of messages (default: 100)")
    consume.add_argument("--format", choices=["jsonl", "text"], default="jsonl")
    consume.add_argument("--output", help="also write output to a UTF-8 file")
    consume.add_argument("--append", action="store_true", help="append to --output instead of replacing it")
    consume.add_argument("--quiet", action="store_true", help="do not print to stdout")

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    root = _app_root()
    logger = configure_logging(root) if args.logenable else logging.getLogger("broker_explorer.cli")
    if not args.logenable:
        logger.addHandler(logging.NullHandler())
    store = ConfigStore()

    try:
        if args.command == "profiles":
            values = [{"id": p.id, "name": p.name, "type": p.connector_type, "enabled": p.enabled,
                       "config": safe_config(p.config)} for p in store.load_connections()]
            output = json.dumps(values, ensure_ascii=False, indent=2) if args.json else "\n".join(
                f"{p['name']}\t{p['type']}\t{p['id']}" for p in values
            )
            print(output or "No profiles saved.")
            return 0

        profile, config, secrets = _load_profile(args, store)
        registry = ConnectorRegistry(root / "plugins")
        connector = registry.get(profile.connector_type)
        logger.info("CLI command=%s profile_id=%s profile_name=%s connector=%s config=%s secret_keys=%s",
                    args.command, profile.id, profile.name, profile.connector_type,
                    safe_config(config), sorted(secrets.keys()))
        started = time.monotonic()

        if args.command == "test":
            result = connector.test_connection(config, secrets)
            print(result)
            logger.info("CLI connection test succeeded elapsed=%.3fs", time.monotonic() - started)
            return 0

        if args.command in ("resources", "list"):
            result = connector.list_resources(config, secrets)
            payload = {
                group: [{"name": r.name, "kind": r.kind, "details": r.details} for r in items]
                for group, items in result.items()
            }
            rendered = json.dumps(payload, ensure_ascii=False, indent=2, default=_json_default)
            _write_output(rendered, args.output, args.quiet)
            logger.info("CLI resource listing completed groups=%s elapsed=%.3fs",
                        {k: len(v) for k, v in result.items()}, time.monotonic() - started)
            return 0

        if args.command in ("send", "publish"):
            if args.value_file:
                raw_value: Any = Path(args.value_file).expanduser().read_bytes()
                if args.json:
                    raw_value = json.loads(raw_value.decode("utf-8-sig"))
            else:
                raw_value = sys.stdin.read() if args.value == "-" else args.value
                if args.json:
                    raw_value = json.loads(raw_value)
            headers = {}
            for entry in args.header:
                if "=" not in entry:
                    raise ValueError(f"Invalid --header {entry!r}; expected NAME=VALUE")
                key, value = entry.split("=", 1)
                headers[key.strip()] = value.strip()
            logger.info("CLI publish starting resource=%s key_present=%s value_type=%s value_size=%s headers=%s partition=%s",
                        args.resource, args.key is not None, type(raw_value).__name__,
                        len(raw_value) if hasattr(raw_value, "__len__") else None,
                        sorted(headers.keys()), args.partition)
            result = connector.publish_message(config, secrets, args.resource, args.key,
                                               raw_value, headers=headers, partition=args.partition)
            print(result)
            logger.info("CLI publish succeeded resource=%s elapsed=%.3fs", args.resource, time.monotonic() - started)
            return 0

        if args.command in ("consume", "read"):
            if args.limit < 1:
                raise ValueError("--limit must be >= 1")
            positions = {"oldest": "Oldest", "newest": "Newest", "offset": "Specific Offset", "timestamp": "Timestamp"}
            if args.position in ("offset", "timestamp") and args.offset is None:
                raise ValueError("--offset is required with --from offset or --from timestamp")
            offset: int | str | None = args.offset
            if args.position in ("offset", "timestamp"):
                try:
                    offset = int(args.offset)
                except ValueError as exc:
                    raise ValueError("--offset must be an integer for this adapter") from exc
            logger.info("CLI consume starting resource=%s position=%s offset=%s limit=%d",
                        args.resource, args.position, offset, args.limit)
            records = connector.retrieve_messages(config, secrets, args.resource,
                                                   positions[args.position], offset, args.limit)
            if args.format == "jsonl":
                rendered = "\n".join(json.dumps(_message_dict(r), ensure_ascii=False, default=_json_default) for r in records)
            else:
                lines = []
                for r in records:
                    lines.append(f"partition={r.partition} offset={r.position} timestamp={r.timestamp} key={r.key!r}\n{r.value}")
                rendered = "\n\n".join(lines)
            _write_output(rendered, args.output, args.quiet, append=args.append)
            logger.info("CLI consume completed records=%d resource=%s elapsed=%.3fs",
                        len(records), args.resource, time.monotonic() - started)
            return 0

        parser.error("Unsupported command")
    except KeyboardInterrupt:
        logger.warning("CLI interrupted by user")
        return 130
    except Exception:
        logger.exception("CLI command failed command=%s", getattr(args, "command", "unknown"))
        print("ERROR: operation failed. Enable diagnostics with -logenable; details are in broker_explorer_log.txt.", file=sys.stderr)
        if args.logenable:
            print(f"Log: {root / 'broker_explorer_log.txt'}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
