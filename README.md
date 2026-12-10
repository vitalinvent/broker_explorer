# Broker Explorer

**A portable Python GUI and CLI for Apache Kafka, RabbitMQ, NATS JetStream, and Redis Streams.**

Broker Explorer is a multi-broker message browser and administration client for developers who work with event-driven systems, message queues, and streaming platforms. It brings several broker types into one desktop workspace: save connection profiles, browse broker resources, inspect and publish messages, review consumer information, and automate common tasks from a command line.

The desktop interface is built with **PySide6** and follows the familiar connection-tree and tabbed-workspace approach used by Kafka browser tools. A connector-based architecture keeps broker-specific behavior separate and makes it possible to add new transports without rewriting the main application.

> **Project status:** early development (0.1.3). Broker capabilities differ, and not every operation is available on every transport. See [Supported Brokers](#supported-brokers) and [Current Limitations](#current-limitations) before using it in production.

## Key Features

- **One desktop client for four brokers** — connect to Apache Kafka, RabbitMQ, NATS JetStream, and Redis Streams from a single application.
- **Connection profiles** — create named profiles, edit broker settings, test connections, and import or export non-secret configuration.
- **Broker resource browser** — explore Kafka brokers, topics and partitions; RabbitMQ queues and exchanges; NATS streams, subjects and consumers; and Redis streams and consumer groups.
- **Message viewer and producer** — read messages, inspect keys, values, timestamps and headers, and publish new records using broker-specific adapters.
- **Kafka topic metadata** — display partition count, out-of-sync replica count, replication factor, and an offset-based estimate of retained messages in the topic tree.
- **Search and filtering** — search the currently retrieved message set by text, regular expression (RegEx), or JSONPath; filter visible rows in the data table.
- **Message import and export** — work with JSON, JSONL and CSV files; export retrieved records or publish records from a file.
- **Consumer information and offsets** — inspect available consumer-group or stream-group details and update offsets where the broker adapter supports it.
- **Command-line automation** — test connections, list resources, publish messages, and read bounded batches to the terminal or an output file.
- **Extensible connector plugins** — add another broker by implementing the `BrokerConnector` interface and placing a Python module in `plugins/`.
- **Portable configuration and diagnostics** — keep application data beside the executable and optionally write detailed, redacted diagnostics to `broker_explorer_log.txt`.

## Supported Brokers

| Broker | Browse resources | Read messages | Publish | Additional support |
|---|---|---|---|---|
| **Apache Kafka** | Brokers, topics, partitions, consumer groups | Yes | Yes | Topic configuration, consumer offsets where supported, Schema Registry subject listing, Kafka Connect connector listing, basic topic metadata metrics |
| **RabbitMQ** | Queues and exchanges through the Management HTTP API | Queue preview | Yes | AMQP connection, queue/exchange discovery when the Management plugin is enabled |
| **NATS JetStream** | Streams, subjects and consumers | Stream preview | Yes | JetStream metadata and consumer information |
| **Redis Streams** | Stream keys and consumer groups | Yes | Yes | Stream metadata, `XDEL` for selected entries, consumer-group cursor update |

Broker APIs do not share identical semantics. For example, Kafka is an append-only log and does not support deleting an arbitrary individual record through the normal consumer API. RabbitMQ message preview uses `basic_get` and requeues the message after inspection. Redis Streams supports deleting selected entries with `XDEL`.

## Tech Stack

- **Language:** Python 3.12 recommended; Python 3.11+ supported. On Windows, use Python 3.13.1 or later if using the Python 3.13 series.
- **Desktop UI:** PySide6 / Qt
- **Kafka client:** `kafka-python`
- **RabbitMQ client:** `pika`
- **NATS client:** `nats-py` (2.x)
- **Redis client:** `redis-py`
- **HTTP / integrations:** `requests`
- **Message search:** `jsonpath-ng`
- **Portable packaging:** PyInstaller
- **Architecture:** broker adapter interface, JSON connection profiles, Python worker threads, optional file logging

## Installation

### Requirements

- Windows 10/11 or a Linux desktop environment
- Python 3.12 recommended (64-bit on Windows)
- Network access to PyPI for the first dependency installation
- Network access to the broker or brokers you want to connect to

For Windows, avoid CPython 3.13.0: use Python 3.12 or Python 3.13.1+.

### Windows

1. Clone or download this repository.
2. Install Python 3.12 (64-bit) and ensure the Python Launcher (`py`) is available.
3. Run the application launcher:

```bat
run_windows.bat
```

To enable verbose diagnostics:

```bat
run_windows.bat -logenable
```

The launcher creates a local `.venv`, installs `requirements.txt`, and starts the desktop application.

### Linux

Install Python 3, `python3-venv`, and the Qt platform libraries required by PySide6. Then run:

```bash
chmod +x run_linux.sh run_cli_linux.sh
./run_linux.sh
```

Enable diagnostics with:

```bash
./run_linux.sh -logenable
```

### Install dependencies manually

```bash
python -m venv .venv

# Windows PowerShell
.venv\Scripts\Activate.ps1

# Linux
# source .venv/bin/activate

python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

## Usage

### Desktop application

1. Start Broker Explorer.
2. Open **File → Add New Connection** or click the **+** button in the connection tree.
3. Enter a connection name and choose a broker type.
4. Configure the broker endpoint and security settings.
5. Click **Test Connection**, then save the profile.
6. Select the profile and click **Connect**.
7. Select a topic, queue, stream or subject to inspect its metadata and available actions.

The **Data** tab provides message retrieval, message publishing, filtering, search, import/export, and message details. The **Consumers / Offsets** tab shows consumer information exposed by the selected adapter.

### Command-line interface

Broker Explorer includes `broker_explorer_cli.py` for scripting and automation. The CLI uses the same saved connection profiles as the desktop application.

List saved profiles:

```bash
python broker_explorer_cli.py profiles
python broker_explorer_cli.py profiles --json
```

Test a broker connection:

```bash
python broker_explorer_cli.py -logenable test --profile "Local Kafka"
```

List topics, queues, streams and other resources:

```bash
python broker_explorer_cli.py resources --profile "Local Kafka" --output resources.json
```

Publish a string message:

```bash
python broker_explorer_cli.py send \
  --profile "Local Kafka" \
  --topic orders \
  --key 1001 \
  --value "order received"
```

Publish JSON from a file with message headers:

```bash
python broker_explorer_cli.py send \
  --profile "Local Kafka" \
  --topic orders \
  --value-file order.json \
  --json \
  --header source=cli \
  --header environment=development
```

Read the latest 100 messages to the terminal and a JSON Lines file:

```bash
python broker_explorer_cli.py consume \
  --profile "Local Kafka" \
  --topic orders \
  --from newest \
  --limit 100 \
  --format jsonl \
  --output orders.jsonl
```

Read from a specific offset and append the output:

```bash
python broker_explorer_cli.py consume \
  --profile "Local Kafka" \
  --topic orders \
  --from offset \
  --offset 500 \
  --limit 200 \
  --output orders.jsonl \
  --append
```

Send a JSON payload through standard input:

```bash
cat order.json | python broker_explorer_cli.py send \
  --profile "Local Kafka" \
  --topic orders \
  --value - \
  --json
```

The CLI supports `test`, `resources` (`list`), `send` (`publish`), `consume` (`read`), and `profiles`. Run `python broker_explorer_cli.py --help` or append `--help` to a command for all options.

#### CLI credentials

Credentials are not accepted as command-line options and are not saved in exported connection profiles. Provide them through environment variables, for example:

```powershell
$env:BE_USERNAME = "service-user"
$env:BE_PASSWORD = "your-password"
python broker_explorer_cli.py test --profile "Local Kafka"
```

Or provide a JSON object of connector secret fields through `BE_SECRETS_JSON`:

```powershell
$env:BE_SECRETS_JSON = '{"username":"service-user","password":"your-password"}'
```

The keys in this JSON object must match the secret field names used by the selected connector. Avoid placing real credentials in shell history or scripts committed to source control.

### Diagnostic logging

Logging is opt-in. Start the GUI or CLI with `-logenable` / `--logenable`:

```bash
python app.py -logenable
python broker_explorer_cli.py -logenable test --profile "Local Kafka"
```

The application writes `broker_explorer_log.txt` to the application directory (next to the executable or source entry point). It includes connection stages, sanitized configuration, operation timings, Python exceptions, Qt messages, and worker errors. Passwords, tokens, message bodies, keys and header values are deliberately excluded or redacted. Review the log before sharing it because it can still contain broker addresses, profile names, resource names and other operational metadata.

## Portable Build

PyInstaller build scripts create separate one-file GUI and CLI executables.

**Windows:**

```bat
build_portable_windows.bat
```

**Linux:**

```bash
./build_portable_linux.sh
```

The build outputs are placed in `dist/`:

- `broker_explorer.exe` / `broker_explorer` — desktop GUI
- `broker_explorer_cli.exe` / `broker_explorer_cli` — command-line client
- `portable.mode` — enables portable data storage
- `plugins/` — connector plugin directory
- `data/` — connection profiles and preferences (created as needed)

Copy the executables and the accompanying `portable.mode`, `plugins/`, and `data/` items together. Build separately on each target operating system; a Windows executable is not a Linux executable.

## Extending Broker Explorer

Broker-specific operations are isolated behind `BrokerConnector` in `broker_explorer/base.py`. To add a connector:

1. Create a Python module in `plugins/`.
2. Implement a class derived from `BrokerConnector`.
3. Give it a unique `type_id`, a `display_name`, `default_config()` and `settings_schema()`.
4. Implement `test_connection()`, `list_resources()`, `retrieve_messages()` and `publish_message()`.
5. Implement optional methods such as `get_resource_config()`, `update_resource_config()`, `delete_messages()`, `list_consumer_details()` and `move_consumer_offset()` when the broker supports them.
6. Install the adapter's client library into the same Python environment.
7. Restart Broker Explorer. The plugin loader discovers Python modules in `plugins/` at startup.

See [`docs/example_connector.py`](docs/example_connector.py) for a minimal adapter example and [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) for the application structure.

## Data and Security

When `portable.mode` is present, application data is stored in `data/` beside the application:

- `connections.json` — connection profile names and non-secret settings
- `preferences.json` — UI preferences
- `local_schemas/` — local schema files listed in the Kafka tree

Passwords, tokens and other secret values are kept in memory for the current desktop session and are not written into connection JSON files or connection exports. The CLI reads credentials from environment variables. Protect the portable folder and diagnostic log as operational data; connection endpoints and resource names can still be sensitive in some environments.

## Current Limitations

Broker capabilities and semantics differ. This is an early development release, not a feature-complete replacement for dedicated broker administration products.

- **No continuous tail/follow mode yet.** Message retrieval is a bounded, one-shot operation. The CLI `consume` command reads up to the requested limit and exits.
- **Kafka record deletion is not supported.** Kafka's normal consumer API does not delete individual records.
- **Kafka topic message count is an estimate.** It is calculated from beginning/end offsets and may not equal the exact number of retained physical records, especially with compaction or deleted segments.
- **Kafka size metric is not displayed.** A reliable topic size requires broker-side metrics or additional APIs not currently integrated.
- **Kafka ACLs/quotas and ksqlDB query execution are not implemented.** Kafka Connect connectors and Schema Registry subjects can be listed when their REST endpoints are configured; schema decoding is not implemented.
- **Avro/Protobuf decoding is not yet available.** Local schema files can be listed, but they are not currently used to decode message payloads.
- **Some Kafka SASL mechanisms need external providers.** GSSAPI, OAuth bearer and AWS MSK IAM require broker-specific authentication support not bundled with the base Python client configuration.
- **RabbitMQ preview requeues messages.** It does not acknowledge and permanently consume messages.
- **Offset and timestamp behavior is adapter-specific.** Not every broker has Kafka-like offsets, and some selectors may have different meanings or be unsupported by a given adapter.
- **Some consumer offset operations require an inactive group** and suitable broker permissions.

Use a test broker before running administrative or destructive operations against production systems.

## License

No license has been specified in this repository yet. Add a `LICENSE` file before publishing the project as open source. Until a license is selected and included, users should not assume that they have permission to reuse, modify, or redistribute the code. If you choose MIT, Apache-2.0, GPL-3.0 or another license, ensure the repository's `LICENSE` file matches that choice.

## Contributing

Bug reports, broker compatibility fixes, documentation improvements and new connector plugins are welcome. When reporting a connection issue, include the broker type, Python version, client-library version and a sanitized log excerpt. Never include passwords, tokens, private keys or production message payloads in an issue.
