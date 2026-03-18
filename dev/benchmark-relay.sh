#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEV_DIR="${ROOT_DIR}/dev"
COMPOSE_FILE="${DEV_DIR}/docker-compose.yml"
KAFKA_BIN="/opt/kafka/bin"
MESSAGE_COUNT="${MESSAGE_COUNT:-100000}"
PARTITION_COUNT="${PARTITION_COUNT:-12}"
RECORD_SIZE="${RECORD_SIZE:-200}"
MAX_IN_FLIGHT_PER_PARTITION="${MAX_IN_FLIGHT_PER_PARTITION:-8192}"
MAX_IN_FLIGHT_BYTES="${MAX_IN_FLIGHT_BYTES:-134217728}"
LINGER_MS="${LINGER_MS:-50}"
RUN_ID="$(date +%s)"
SOURCE_TOPIC="bench-${RUN_ID}"
DESTINATION_TOPIC="bench-replica-${RUN_ID}"
CONFIG_FILE="${ROOT_DIR}/target/hermes-bench-${RUN_ID}.toml"
OFFSET_FILE="${ROOT_DIR}/target/hermes-bench-${RUN_ID}-offsets.json"
LOG_FILE="${ROOT_DIR}/target/hermes-bench-${RUN_ID}.log"
PRODUCER_RESULTS_FILE="${ROOT_DIR}/target/hermes-bench-${RUN_ID}-producer.txt"
HERMES_PID=""

cleanup() {
  if [[ -n "${HERMES_PID}" ]] && kill -0 "${HERMES_PID}" 2>/dev/null; then
    kill "${HERMES_PID}" 2>/dev/null || true
    wait "${HERMES_PID}" 2>/dev/null || true
  fi
}

monotonic_ns() {
  python3 -c 'import time; print(time.perf_counter_ns())'
}

format_seconds() {
  python3 -c 'import sys; print(f"{int(sys.argv[1]) / 1_000_000_000:.3f}")' "$1"
}

format_rate() {
  python3 -c 'import sys; count = int(sys.argv[1]); duration_ns = int(sys.argv[2]); rate = 0.0 if duration_ns == 0 else count / (duration_ns / 1_000_000_000); print(f"{rate:.2f}")' "$1" "$2"
}

wait_for_kafka() {
  local container="$1"
  local bootstrap_server="$2"

  for _ in $(seq 1 60); do
    if docker exec "${container}" "${KAFKA_BIN}/kafka-topics.sh" --bootstrap-server "${bootstrap_server}" --list >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done

  echo "Timed out waiting for ${container} to accept Kafka commands" >&2
  return 1
}

wait_for_hermes_running() {
  for _ in $(seq 1 30); do
    if [[ -n "${HERMES_PID}" ]] && kill -0 "${HERMES_PID}" 2>/dev/null; then
      return 0
    fi
    sleep 1
  done

  echo "Hermes exited before the benchmark started" >&2
  [[ -f "${LOG_FILE}" ]] && cat "${LOG_FILE}" >&2
  return 1
}

topic_message_count() {
  local container="$1"
  local bootstrap_server="$2"
  local topic="$3"

  local offsets
  offsets="$(docker exec "${container}" "${KAFKA_BIN}/kafka-get-offsets.sh" --bootstrap-server "${bootstrap_server}" --topic "${topic}" --time latest)"

  if [[ -z "${offsets}" ]]; then
    echo 0
    return 0
  fi

  python3 -c 'import sys; total = 0
for line in sys.argv[1].splitlines():
    parts = line.rsplit(":", 1)
    total += int(parts[1])
print(total)' "${offsets}"
}

wait_for_topic_count() {
  local container="$1"
  local bootstrap_server="$2"
  local topic="$3"
  local expected_count="$4"

  for _ in $(seq 1 300); do
    if [[ "$(topic_message_count "${container}" "${bootstrap_server}" "${topic}")" == "${expected_count}" ]]; then
      return 0
    fi

    sleep 1
  done

  echo "Timed out waiting for ${expected_count} messages on ${topic}" >&2
  return 1
}

trap cleanup EXIT

mkdir -p "${ROOT_DIR}/target"

cat > "${CONFIG_FILE}" <<EOF
[relay]
offset_file = "${OFFSET_FILE}"
flush_offsets_every_ms = 1000
max_in_flight_per_partition = ${MAX_IN_FLIGHT_PER_PARTITION}
max_in_flight_bytes = ${MAX_IN_FLIGHT_BYTES}
client_id = "hermes-bench"
retry_backoff_ms = 500
metadata_timeout_ms = 10000
queue_timeout_ms = 30000

[source]
bootstrap_servers = "localhost:29092"

[source.properties]
"fetch.min.bytes" = "65536"
"fetch.wait.max.ms" = "25"
"queued.min.messages" = "100000"
"queued.max.messages.kbytes" = "262144"

[destination]
bootstrap_servers = "localhost:39092"

[destination.properties]
acks = "1"
"max.in.flight.requests.per.connection" = "1"
"linger.ms" = "${LINGER_MS}"
"batch.num.messages" = "50000"
"batch.size" = "1048576"
"queue.buffering.max.kbytes" = "1048576"
"compression.type" = "none"

[[topics]]
name = "benchmark-test"
source_topic = "${SOURCE_TOPIC}"
destination_topic = "${DESTINATION_TOPIC}"
initial_offset = "earliest"
EOF

docker compose -f "${COMPOSE_FILE}" up -d

wait_for_kafka source-kafka source-kafka:9092
wait_for_kafka destination-kafka destination-kafka:9092

docker exec source-kafka "${KAFKA_BIN}/kafka-topics.sh" --bootstrap-server source-kafka:9092 --create --if-not-exists --topic "${SOURCE_TOPIC}" --partitions "${PARTITION_COUNT}" --replication-factor 1 >/dev/null
docker exec destination-kafka "${KAFKA_BIN}/kafka-topics.sh" --bootstrap-server destination-kafka:9092 --create --if-not-exists --topic "${DESTINATION_TOPIC}" --partitions "${PARTITION_COUNT}" --replication-factor 1 >/dev/null

cargo build --release >/dev/null

START_NS="$(monotonic_ns)"
docker exec source-kafka "${KAFKA_BIN}/kafka-producer-perf-test.sh" --topic "${SOURCE_TOPIC}" --num-records "${MESSAGE_COUNT}" --throughput -1 --record-size "${RECORD_SIZE}" --producer-props bootstrap.servers=source-kafka:9092 acks=1 linger.ms=${LINGER_MS} batch.size=262144 buffer.memory=134217728 compression.type=none >"${PRODUCER_RESULTS_FILE}"
PRODUCE_DONE_NS="$(monotonic_ns)"
wait_for_topic_count source-kafka source-kafka:9092 "${SOURCE_TOPIC}" "${MESSAGE_COUNT}"

HERMES_START_NS="$(monotonic_ns)"
RUST_LOG=warn "${ROOT_DIR}/target/release/hermes" --config "${CONFIG_FILE}" >"${LOG_FILE}" 2>&1 &
HERMES_PID="$!"
wait_for_hermes_running
wait_for_topic_count destination-kafka destination-kafka:9092 "${DESTINATION_TOPIC}" "${MESSAGE_COUNT}"
HERMES_END_NS="$(monotonic_ns)"

if [[ ! -f "${OFFSET_FILE}" ]]; then
  echo "Benchmark failed: offset file was not written" >&2
  [[ -f "${LOG_FILE}" ]] && cat "${LOG_FILE}" >&2
  exit 1
fi

PRELOAD_DURATION_NS="$((PRODUCE_DONE_NS - START_NS))"
HERMES_DRAIN_DURATION_NS="$((HERMES_END_NS - HERMES_START_NS))"

echo "Relay benchmark passed"
echo "- message count: ${MESSAGE_COUNT}"
echo "- partitions: ${PARTITION_COUNT}"
echo "- record size (bytes): ${RECORD_SIZE}"
echo "- max in-flight bytes: ${MAX_IN_FLIGHT_BYTES}"
echo "- linger.ms: ${LINGER_MS}"
echo "- source topic: ${SOURCE_TOPIC}"
echo "- destination topic: ${DESTINATION_TOPIC}"
echo "- source preload duration (s): $(format_seconds "${PRELOAD_DURATION_NS}")"
echo "- Hermes drain duration (s): $(format_seconds "${HERMES_DRAIN_DURATION_NS}")"
echo "- Hermes drain throughput (msg/s): $(format_rate "${MESSAGE_COUNT}" "${HERMES_DRAIN_DURATION_NS}")"
echo "- Hermes binary: ${ROOT_DIR}/target/release/hermes"
echo "- producer perf log: ${PRODUCER_RESULTS_FILE}"
echo "- Hermes log: ${LOG_FILE}"
