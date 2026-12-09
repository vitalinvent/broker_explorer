# Broker Explorer

Portable desktop client for **Apache Kafka**, **RabbitMQ**, **NATS JetStream** and **Redis Streams**. The interface follows the familiar Offset Explorer layout: menu bar, connection tree, resource properties, config/data/consumer tabs, message detail preview and import/export tools.

> Build: 0.1.0 (initial functional foundation). This is an extensible client foundation, not a feature-for-feature replacement for Offset Explorer 4.x. Broker capabilities differ, and the adapter reports unsupported actions instead of pretending that all brokers behave like Kafka.

## Run

### Windows 10/11

1. Install Python 3.11 or newer (64-bit).
2. Extract the folder.
3. Run `run_windows.bat`. It creates a local `.venv`, installs the requirements and starts the app.

### Linux

1. Install Python 3.11+, `python3-venv`, and the Qt platform libraries required by PySide6.
2. Run `./run_linux.sh`. It creates `.venv` beside the application and starts the app.

The first run needs internet access to install the Python packages. After installation, the application and broker adapters work offline from the local environment, while the brokers themselves must of course be reachable.

## Portable build (copy-and-run folder)

The run scripts create a local virtual environment that is portable only within the same OS/architecture. To produce a self-contained folder for the target OS, run:

- Windows: `build_portable_windows.bat`
- Linux: `./build_portable_linux.sh`

The output is in `dist/BrokerExplorer/`. Copy the whole folder, not only the executable. The `data/` directory is created beside the executable and stores profiles/preferences. Build on each target OS separately; a Windows binary cannot be built as a native Linux executable and vice versa.

## Connections

Use **File → Add New Connection** (or `+` in the tree). Select a connection type, give it a display name and fill in its settings. Each type has Properties, Security and Advanced tabs; Kafka also has a SASL tab.

Supported adapters:

| Broker | Implemented operations | Notes |
|---|---|---|
| Apache Kafka | Metadata/topics/partitions, consumer group discovery and offsets, read messages, publish, topic config read/write, consumer offset update when the group is inactive, Schema Registry subject listing and Kafka Connect connector listing | Python client uses PEM certificates. Java JKS/JAAS fields are retained for migration/reference but are not consumed by kafka-python. ksqlDB is currently shown as a service reference; its query browser is not implemented. |
| RabbitMQ | AMQP connection, Management API queue/exchange discovery, non-destructive queue peek, publish | Queue discovery requires the RabbitMQ Management plugin/API. `basic_get` requeues after preview; the message is not consumed. Exchange publishing uses the profile's default routing key. |
| NATS JetStream | Stream/subject/consumer discovery, stream preview, publish | Stream preview uses an ephemeral pull subscription. Subject filtering currently chooses the first configured stream subject. |
| Redis Streams | Stream key discovery, read entries, publish entries, delete selected entries, stream metadata and group discovery | Uses SCAN with a configurable key pattern and maximum key count. |

### Credentials

Passwords, Kafka SASL credentials, TLS client secrets and NATS tokens are **session-only**. They are intentionally not written to `connections.json` or exported. Re-enter them after restarting the application. This avoids silently placing plaintext secrets in a portable folder. Connection profiles and non-secret settings are stored in JSON.

## Tree and workspace

- Connection roots can be connected by double-click or the **Connect** toolbar action.
- Kafka topics expand to partition nodes. Select a topic or partition and use **Data → Retrieve Messages**.
- RabbitMQ queues can be browsed and exchanges can be selected as publishing targets.
- NATS streams and subjects are listed separately.
- Redis Streams are discovered by key pattern; stream groups appear in the Consumers group.
- Kafka Schema Registry subjects and Kafka Connect connector names are listed when their REST endpoints are configured. Local schema files are listed from `data/local_schemas/`.
- Message Data offers Oldest/Newest/Specific Offset/Timestamp selectors, a record limit, key/value/header preview, JSON pretty-print, save-to-file, filtering, find (Contains/RegEx/JSONPath), import/export, test-data generation and a basic partition/shard visualization.
- The Config tab is populated where an adapter provides resource configuration. Kafka topic config changes are sent through the Kafka admin client. Other adapters report unsupported writes where applicable.

## Extend with another connection type

Drop a `.py` file into the `plugins/` directory. The file must define one or more classes derived from `broker_explorer.base.BrokerConnector`. The class must supply a unique `type_id`, `display_name`, `default_config()`, `settings_schema()` and implement `test_connection`, `list_resources`, `retrieve_messages`, and `publish_message`.

A minimal example is in [`docs/example_connector.py`](docs/example_connector.py). Plugin files are loaded at application startup. Install any additional package required by your adapter into the same Python environment and add it to your local deployment requirements.

## Data layout

When `portable.mode` is present, all application data is stored in `./data/` beside the application:

- `connections.json` — non-secret connection profiles
- `preferences.json` — interface preferences (language selection is saved; translation is not included in this initial build)
- `local_schemas/` — optional local `.avsc`, `.proto`, `.json` and `.txt` schema files (listed under Kafka connections)

Remove `portable.mode` to use the normal per-user config directory instead.

## Dependencies

- Python 3.11+
- PySide6
- kafka-python
- pika
- nats-py
- redis
- requests
- jsonpath-ng

Individual broker client libraries are only needed for their corresponding adapter; PySide6 is required for the GUI.

## Limitations / safety notes

This version uses a worker thread for network operations, but operations are currently one-shot rather than continuous tail subscriptions. Stop is therefore disabled. Local schema files are listed but not yet used to decode Avro/Protobuf payloads. Kafka ACLs/quotas and ksqlDB query execution are not implemented. Some SASL mechanisms (notably GSSAPI, OAuth bearer and AWS MSK IAM) require broker-specific authentication providers not bundled here. Kafka is an append-only log from the perspective of ordinary consumer APIs; selected individual records cannot be deleted through this app. RabbitMQ preview requeues retrieved messages. Redis `XDEL` and Kafka offset/config changes are destructive or operationally sensitive, so the app asks for confirmation before deletes/offset moves/config updates. Test changes against a non-production broker first.

### 0.1.1 additions
- 64×64 icon placeholder in About.
- Conway's Game of Life Easter egg (random 64×64 board, click-to-toggle).
- Detailed portable log at `logs/broker_explorer.log`, with redaction of common secret patterns and URL credentials.
- Kafka topic tree metrics loaded once during topic metadata refresh: partitions, out-of-sync replicas, replication factor and an offset-span message-count estimate. Topic size is omitted when reliable size metadata is unavailable.
