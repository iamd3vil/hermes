# Hermes

Hermes is a Kafka relay written in Rust using `tokio` and `rdkafka`.

It reads from topics on one Kafka cluster and republishes to topics on another Kafka cluster while preserving partition mapping:

- `source topic:0 -> destination topic:0`
- `source topic:1 -> destination topic:1`
- and so on

The relay uses manual partition assignment, not Kafka consumer groups for offset management. Offsets are tracked locally in a file managed by the application.

## Features

- Relay one or more topic pairs concurrently
- Preserve partition-to-partition mapping across clusters
- Use async Kafka clients with `rdkafka` + `tokio`
- Manage offsets locally instead of committing to Kafka
- Support configurable startup positions per topic mapping
- Persist offsets periodically instead of on every message
- Provide a simple CLI with `--config` and `--help`

## Delivery semantics

Hermes currently provides at-least-once delivery.

For each partition:

1. consume a message from the source topic partition
2. produce it to the destination topic partition
3. wait for the destination broker ack
4. update the in-memory next offset
5. flush offsets to disk periodically

If the process crashes after a successful produce but before the next offset flush, some messages may be replayed after restart. That can create duplicates, but it avoids losing acknowledged messages.

## How it works

- Hermes validates that the destination topic has at least as many partitions as the source topic.
- It starts one task per source partition.
- Each task creates a manually assigned consumer for exactly one source partition.
- Each consumed record is produced to the same partition number on the destination topic.
- Offsets are stored as the next offset to read for each mapping and partition.
- A background flush task writes offsets to disk every `flush_offsets_every_ms`.

Although librdkafka requires a `group.id` for consumer clients, Hermes does not use `subscribe(...)`, does not join a rebalance flow, and does not commit offsets to Kafka.

## Configuration

Hermes uses a TOML config file.

Example:

```toml
[relay]
offset_file = "offsets.json"
flush_offsets_every_ms = 5000
client_id = "hermes"
retry_backoff_ms = 1000
metadata_timeout_ms = 10000
queue_timeout_ms = 30000

[source]
bootstrap_servers = "source-kafka-1:9092,source-kafka-2:9092"

[source.properties]
# security.protocol = "SASL_SSL"
# sasl.mechanism = "SCRAM-SHA-512"
# sasl.username = "source-user"
# sasl.password = "source-password"

[destination]
bootstrap_servers = "destination-kafka-1:9092,destination-kafka-2:9092"

[destination.properties]
# security.protocol = "SASL_SSL"
# sasl.mechanism = "SCRAM-SHA-512"
# sasl.username = "destination-user"
# sasl.password = "destination-password"

[[topics]]
name = "orders-replay"
source_topic = "orders"
destination_topic = "orders-replica"
initial_offset = "earliest"

[[topics]]
name = "payments-live"
source_topic = "payments"
destination_topic = "payments-dr"
initial_offset = "latest"
```

## Config reference

### `[relay]`

- `offset_file`: local JSON file used to persist offsets
- `flush_offsets_every_ms`: how often in-memory offsets are flushed to disk
- `client_id`: base client identifier used for Kafka clients
- `retry_backoff_ms`: retry delay after consumer receive errors
- `metadata_timeout_ms`: timeout used when fetching topic metadata
- `queue_timeout_ms`: producer queue timeout passed to `rdkafka`

### `[source]` and `[destination]`

- `bootstrap_servers`: Kafka bootstrap server list
- `properties`: extra librdkafka properties passed through as-is

Use `properties` for SASL, TLS, timeouts, or other cluster-specific settings.

### `[[topics]]`

- `name`: optional stable identifier for the mapping; recommended when running multiple topic pairs
- `source_topic`: source Kafka topic
- `destination_topic`: destination Kafka topic
- `initial_offset`: where to start if no local offset exists yet

Supported `initial_offset` values:

- `"earliest"`
- `"latest"`
- an absolute numeric offset such as `12345`

## Offset file

Offsets are stored in a local JSON file keyed by topic mapping and partition.

Hermes stores the next offset to consume, not the last one already processed.

Example:

```json
{
  "mappings": {
    "orders-replay": {
      "0": 1051,
      "1": 982
    }
  }
}
```

## CLI

```text
Usage: hermes [OPTIONS]

Optional arguments:
  -h, --help           show help information
  -c, --config CONFIG  path to TOML config file
```

## Running

1. Copy the example config.
2. Fill in your broker addresses, auth settings, and topic mappings.
3. Run the relay.

```bash
cp hermes.toml.example hermes.toml
cargo run -- --config hermes.toml
```

For a release build:

```bash
cargo build --release
./target/release/hermes --config hermes.toml
```

## Logging

Hermes uses `tracing`.

By default it logs at `info` level. You can override that with `RUST_LOG`:

```bash
RUST_LOG=debug cargo run -- --config hermes.toml
```

## Operational notes

- Destination topics should usually be created ahead of time.
- Destination topics must have at least as many partitions as source topics.
- Messages can be duplicated after crashes because offsets flush periodically.
- Message key, payload, timestamp, and headers are forwarded.
- Offset persistence is local to the process host unless the offset file is placed on shared durable storage.

## Development

Build locally:

```bash
cargo build
```

Format locally:

```bash
cargo fmt
```

## Future improvements

- metrics and health endpoints
- dirty-flush metrics and flush logging
- integration tests with local Kafka containers
- batching or backpressure tuning knobs
- optional transactional or stronger delivery modes
