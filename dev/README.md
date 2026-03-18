# Local Kafka dev setup

Start the two local Kafka brokers:

```bash
docker compose -f dev/docker-compose.yml up -d
```

Run Hermes against the static local topics from `dev/hermes.local.toml`:

```bash
cargo run -- --config dev/hermes.local.toml
```

The local config enables producer-side batching with `linger.ms`, a higher in-flight limit per partition, and a larger global in-flight byte budget.

Run the end-to-end smoke test:

```bash
bash dev/test-local-relay.sh
```

Run the bulk relay verification with `kaf` and 10,000 messages:

```bash
bash dev/test-bulk-relay.sh
```

You can override the message count if needed:

```bash
MESSAGE_COUNT=50000 bash dev/test-bulk-relay.sh
```

Run the fast benchmark script with 100,000 messages and timing output:

```bash
bash dev/benchmark-relay.sh
```

The benchmark uses:

- `target/release/hermes`
- Kafka's built-in `kafka-producer-perf-test.sh`
- preloaded source topics so the timing reflects Hermes draining an existing backlog
- multiple partitions, a larger in-flight byte budget, and more aggressive benchmark-only producer settings

You can override the message count and partition count for different runs:

```bash
MESSAGE_COUNT=250000 PARTITION_COUNT=16 bash dev/benchmark-relay.sh
```

Compare against `zerodha/kaf-relay` with the same local Kafka setup:

```bash
KAF_RELAY_DIR=/Users/sarat/projects/personal/kaf-relay bash dev/benchmark-kaf-relay.sh
```

Stop and remove the local Kafka brokers:

```bash
docker compose -f dev/docker-compose.yml down -v
```
