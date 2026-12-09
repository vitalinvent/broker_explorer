# Broker Explorer

Portable desktop client for **Apache Kafka**, **RabbitMQ**, **NATS JetStream** and **Redis Streams**. The interface follows the familiar Offset Explorer layout: menu bar, connection tree, resource properties, config/data/consumer tabs, message detail preview and import/export tools.

> Build: 0.1.3 (expanded diagnostics, worker shutdown safety and CLI automation). This is an extensible client foundation, not a feature-for-feature replacement for Offset Explorer 4.x. Broker capabilities differ, and the adapter reports unsupported actions instead of pretending that all brokers behave like Kafka.

## Run

### Windows 10/11

1. Install Python 3.12 (64-bit) or Python 3.13.1+; avoid Python 3.13.0 on Windows due to a fixed CPython shutdown bug.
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

The output contains two one-file binaries: `dist/broker_explorer.exe` (GUI) and `dist/broker_explorer_cli.exe` (console), plus `portable.mode`, `plugins/` and `data/`. Copy these together. Build on each target OS separately; a Windows binary cannot be built as a native Linux executable and vice versa.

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

### Historical 0.1.1 additions
- Added the original About icon placeholder and first Conway Life implementation.
- Kafka topic tree metrics: partitions, out-of-sync replicas, replication factor and offset-span message-count estimate. Topic size was omitted when reliable size metadata was unavailable.
- The 0.1.1 log path was `logs/broker_explorer.log`; starting with 0.1.2 it is replaced by the opt-in root-level `broker_explorer_log.txt`.


### 0.1.2 diagnostics and automation
- File logging is explicitly enabled with `-logenable` / `--logenable`; it writes `broker_explorer_log.txt` to the application/executable directory (not a `logs/` subfolder).
- Logs include startup/runtime details, safe connection profile parameters, broker connect stages, metadata operations, timing, worker exceptions, Qt warnings and Python crash diagnostics. Passwords, tokens, usernames, JAAS/additional properties and message bodies are not logged.
- The GUI waits for its Python `ThreadPoolExecutor` workers during shutdown, rather than running broker I/O on Qt `QThreadPool` workers. Negative Qt exit statuses are normalized to `1` before `SystemExit` on Windows.
- About now shows a hidden, 64×64-pixel Conway Life game in place of the icon placeholder only after clicking anywhere in About except OK. The timer does not run before activation.
- Added `broker_explorer_cli.py` / `broker_explorer_cli.exe` for test, list, send and consume automation.

## CLI automation

Save a profile once in the GUI, then use its display name or UUID from the command line. In the portable folder: 

```powershell
# Test connection and write diagnostic log
.\broker_explorer_cli.exe -logenable test --profile "Local Kafka"

# List topics/streams/queues as JSON
.\broker_explorer_cli.exe -logenable resources --profile "Local Kafka" --output resources.json

# Publish a string value
.\broker_explorer_cli.exe send --profile "Local Kafka" --topic orders --key 1001 --value "hello"

# Publish JSON from a file, with headers
.\broker_explorer_cli.exe send --profile "Local Kafka" --topic orders --key 1001 --value-file order.json --json --header source=cli --header env=test

# Read the newest 100 messages to terminal and JSONL file
.\broker_explorer_cli.exe consume --profile "Local Kafka" --topic orders --from newest --limit 100 --format jsonl --output orders.jsonl

# Read from an explicit offset; append the output file
.\broker_explorer_cli.exe consume --profile "Local Kafka" --topic orders --from offset --offset 500 --limit 200 --output orders.jsonl --append

# Pipe stdin to the broker (the payload is not included in logs)
type order.json | .\broker_explorer_cli.exe send --profile "Local Kafka" --topic orders --value - --json

# List all saved profile names and IDs
.\broker_explorer_cli.exe profiles
```

On Linux source runs, use `./run_cli_linux.sh` instead of the Windows batch file. CLI credentials are not accepted as command-line arguments. Supply secrets via environment variables, for example `BE_PASSWORD`, `BE_USERNAME`, `BE_TOKEN`, or a JSON object in `BE_SECRETS_JSON` (e.g. `{"username":"svc","password":"..."}`). The JSON object keys match the connector's secret keys. CLI reads the same `data/connections.json` file as the GUI.

The commands `send/publish`, `consume/read`, `resources/list`, and `test` use the saved connection profile. `consume` is a bounded one-shot read, not an infinite tail/follow operation. `--from timestamp` expects the timestamp format accepted by the selected adapter; for Kafka it is Unix epoch milliseconds.


### 0.1.3 reliability and diagnostics
- Centralized safe operation logging now wraps every built-in adapter and third-party `BrokerConnector` plugin: sanitized configuration, secret-key names, operation parameters, duration, result counts and full exception tracebacks. Payload contents and credential values are excluded.
- Added stderr mirroring and retained the Qt message callback so Python interpreter shutdown diagnostics, Qt warnings and native crash diagnostics have a better chance of reaching the opt-in log.
- Moved connection-dialog test requests to its worker pool, wired the result/error signals explicitly, and disabled Save/Cancel until the test finishes.
- Main-window workers use retained Qt signal objects and GUI-thread slots over Python `ThreadPoolExecutor` threads; closing waits for active operations instead of destroying worker state while requests are running. This also avoids the Qt `QThread` + debugger teardown path reported in a separate debugpy issue.
- Plugin loading failures are now written to the same diagnostic log instead of being printed only to a console.
