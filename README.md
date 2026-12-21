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

1. consume from the source topic partition and allow a bounded number of messages to be in flight
2. produce each message to the matching destination topic partition asynchronously
3. advance the next offset only when the destination has acknowledged that record and all earlier records in the partition
4. stop reading new messages when the per-partition or global in-flight limits are reached
5. flush offsets to disk periodically

On shutdown, Hermes cancels outstanding retries and saves progress up to the first unacknowledged record in each partition. If the first of three records fails and the other two succeed, a restart replays all three. Consumers should tolerate duplicates.

Multiple sends can be in flight per partition. Later records can reach Kafka while Hermes retries an earlier record. Set `max_in_flight_per_partition = 1` to prevent this at the cost of throughput.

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
max_in_flight_per_partition = 1024
max_in_flight_bytes = 67108864
client_id = "hermes"
retry_backoff_ms = 1000
metadata_timeout_ms = 10000
queue_timeout_ms = 30000

[source]
bootstrap_servers = "source-kafka-1:9092,source-kafka-2:9092"

[source.properties]
# "security.protocol" = "SASL_SSL"
# "sasl.mechanism" = "SCRAM-SHA-512"
# "sasl.username" = "source-user"
# "sasl.password" = "source-password"

[destination]
bootstrap_servers = "destination-kafka-1:9092,destination-kafka-2:9092"

[destination.properties]
# "security.protocol" = "SASL_SSL"
# "sasl.mechanism" = "SCRAM-SHA-512"
# "sasl.username" = "destination-user"
# "sasl.password" = "destination-password"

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
- `max_in_flight_per_partition`: maximum number of outstanding records per source partition
- `max_in_flight_bytes`: global byte budget for detached in-flight messages across all partitions. A record larger than the budget uses the whole budget until delivery or cancellation
- `client_id`: base client identifier used for Kafka clients
- `retry_backoff_ms`: retry delay after consumer receive errors and produce retry attempts
- `metadata_timeout_ms`: timeout used when fetching topic metadata
- `queue_timeout_ms`: producer queue timeout passed to `rdkafka`

### `[source]` and `[destination]`

- `bootstrap_servers`: Kafka bootstrap server list
- `properties`: extra librdkafka properties passed through as-is

Use `properties` for SASL, TLS, timeouts, or other cluster-specific settings.

Hermes applies these defaults unless you override them in the corresponding properties table.

- `[source.properties]` uses `"fetch.queue.backoff.ms" = "10"` to resume fetching promptly after the consumer queue fills.
- `[destination.properties]` uses `"linger.ms" = "1"` to batch records briefly before sending. The alias `"queue.buffering.max.ms"` also overrides this default.

### TLS configuration

Hermes builds `librdkafka` with OpenSSL. Choose one configuration per endpoint. The examples use `[source.properties]`. Use `[destination.properties]` for the destination, which can have different credentials and certificates.

Quote dotted keys so TOML treats each one as a single key. Set `"ssl.ca.location"` to a bundle containing the CA certificate you trust for the brokers. Keep hostname verification enabled and use broker names or IP addresses listed in their certificates.

**TLS with server authentication**

```toml
[source.properties]
"security.protocol" = "SSL"
"ssl.ca.location" = "/etc/ssl/certs/ca-certificates.crt"
"ssl.endpoint.identification.algorithm" = "https"   # verify broker hostname
```

**TLS with SASL authentication**

```toml
[source.properties]
"security.protocol" = "SASL_SSL"
"sasl.mechanism" = "SCRAM-SHA-512"
"sasl.username" = "hermes-user"
"sasl.password" = "hermes-password"
"ssl.ca.location" = "/etc/ssl/certs/ca-certificates.crt"
```

**Mutual TLS (mTLS)**

```toml
[source.properties]
"security.protocol" = "SSL"
"ssl.ca.location" = "/etc/ssl/certs/ca-certificates.crt"
"ssl.certificate.location" = "/etc/hermes/client.crt"
"ssl.key.location" = "/etc/hermes/client.key"
"ssl.key.password" = "key-password"           # omit if key is unencrypted
"ssl.endpoint.identification.algorithm" = "https"
```

The full set of librdkafka SSL properties is documented at [github.com/confluentinc/librdkafka](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md).

### Throughput tuning

For throughput tuning, producer-side properties such as `linger.ms`, `batch.num.messages`, and `batch.size`, plus consumer-side fetch properties such as `fetch.min.bytes` and `fetch.wait.max.ms`, can be passed through here.

Unless you enable producer idempotence or override the setting, Hermes sets `max.in.flight.requests.per.connection = 1`. This preserves order during retries inside `librdkafka`. Hermes can still retry a failed send separately, as described in [Delivery semantics](#delivery-semantics).

### Fast throughput example

For high-throughput relays, a config like this is a good starting point:

You can start from `hermes.fast.toml.example`.

```toml
[relay]
offset_file = "offsets.json"
flush_offsets_every_ms = 1000
max_in_flight_per_partition = 8192
max_in_flight_bytes = 134217728
client_id = "hermes-fast"
retry_backoff_ms = 500
metadata_timeout_ms = 10000
queue_timeout_ms = 30000

[source]
bootstrap_servers = "source-kafka-1:9092,source-kafka-2:9092"

[source.properties]
"fetch.min.bytes" = "65536"
"fetch.wait.max.ms" = "25"
"queued.min.messages" = "100000"
"queued.max.messages.kbytes" = "262144"

[destination]
bootstrap_servers = "destination-kafka-1:9092,destination-kafka-2:9092"

[destination.properties]
acks = "1"
"max.in.flight.requests.per.connection" = "1"
"linger.ms" = "50"
"batch.num.messages" = "50000"
"batch.size" = "1048576"
"queue.buffering.max.kbytes" = "1048576"
"compression.type" = "none"

[[topics]]
name = "orders-fast"
source_topic = "orders"
destination_topic = "orders-replica"
initial_offset = "earliest"
```

Here `acks = "1"` lets the leader acknowledge writes before replicas have copied them. The producer can wait up to 50 ms to form larger batches.

### `[[topics]]`

- `name`: optional stable identifier for the mapping; recommended when running multiple topic pairs
- `source_topic`: source Kafka topic
- `destination_topic`: destination Kafka topic
- `initial_offset`: where to start if no local offset exists yet

Supported `initial_offset` values:

- `"earliest"`
- `"latest"`
- an absolute numeric offset such as `12345`

On first use, Hermes resolves `"latest"` to a numeric offset and saves it before consuming. Restarts resume from that checkpoint even if the first delivery failed.

If a checkpoint falls outside Kafka's retained range, Hermes stops by default. Check the source retention policy and the saved offset before restarting. To resume at the earliest available record, set `"auto.offset.reset" = "earliest"` under `[source.properties]`. Kafka cannot recover expired records. An explicit `"latest"` reset skips the remaining backlog.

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

Building from source requires a C toolchain, CMake, Make and Perl to compile librdkafka and the bundled OpenSSL.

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
- Messages can be duplicated after retries or restarts.
- Message key, payload, timestamp, and headers are forwarded.
- Offset persistence is local to the process host unless the offset file is placed on shared durable storage.

## Development

Build locally:

```bash
cargo build
```

Or with `just`:

```bash
just build
just test
```

Build a statically linked Linux binary with musl:

```bash
just build-static
```

This uses `cross`, so you do not need a local musl toolchain.

Install `cross` and make sure Docker or Podman is available:

```bash
cargo install cross --git https://github.com/cross-rs/cross
just build-static
```

Format locally:

```bash
cargo fmt
```

## Observability

Hermes exposes a small HTTP server (default `127.0.0.1:9464`) with three
endpoints:

| Path       | Purpose                                                     |
|------------|-------------------------------------------------------------|
| `/metrics` | Prometheus text exposition of relay metrics                 |
| `/healthz` | Liveness probe — `200` while the process is running         |
| `/readyz`  | Readiness probe — `200` once all partition relay tasks have been spawned, `503` during startup/shutdown |

Configure under `[relay]`:

```toml
metrics_enabled = true            # set false (or empty bind) to disable
metrics_bind    = "127.0.0.1:9464"
```

Notable metrics (all prefixed `hermes_`):

- `messages_consumed_total{mapping,partition}` / `_bytes_total`
- `messages_produced_total{mapping,partition}` / `_bytes_total`
- `produce_retries_total`, `produce_errors_total`, `produce_cancelled_total`
- `consume_errors_total`, `metadata_fetch_errors_total{cluster}`
- `in_flight_messages{mapping,partition}` and `in_flight_bytes_available`
- `last_consumed_offset` / `last_persisted_offset` per partition
- `offset_flushes_total{outcome}` + `offset_flush_latency_seconds` histogram
- `produce_latency_seconds{mapping}` and `byte_budget_wait_seconds{mapping}` histograms
- `ready` (0/1) and `partition_relay_tasks_running`

Sample Prometheus scrape config:

```yaml
scrape_configs:
  - job_name: hermes
    static_configs:
      - targets: ["hermes-host:9464"]
```

## Future improvements

- consumer lag gauges via periodic watermark fetches
- integration tests with local Kafka containers
- batching or backpressure tuning knobs
- optional transactional or stronger delivery modes
