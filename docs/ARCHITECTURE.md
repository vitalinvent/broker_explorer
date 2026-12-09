# Architecture

```text
app.py
 ├─ ConnectorRegistry
 │   ├─ built-in adapters: kafka / rabbitmq / nats / redis_streams
 │   └─ plugins/*.py: dynamically loaded BrokerConnector subclasses
 ├─ ConfigStore
 │   ├─ JSON profiles + preferences
 │   └─ in-memory session secret map
 └─ MainWindow (PySide6)
     ├─ connection tree
     ├─ connection editor driven by settings_schema()
     ├─ properties / config / data / consumer workspace
     └─ QThreadPool network workers
```

The UI only knows the common `BrokerConnector` contract. Broker-specific operations stay in each adapter. Connector methods are synchronous and run in a worker thread; NATS wraps its async client in a short-lived asyncio loop per operation. This isolates most broker-specific behavior and makes it straightforward to add another transport without modifying the main window.
