#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEV_DIR="${ROOT_DIR}/dev"
COMPOSE_FILE="${DEV_DIR}/docker-compose.yml"
KAFKA_BIN="/opt/kafka/bin"
KAF_RELAY_DIR="${KAF_RELAY_DIR:-/Users/sarat/projects/personal/kaf-relay}"
MESSAGE_COUNT="${MESSAGE_COUNT:-1000000}"
PARTITION_COUNT="${PARTITION_COUNT:-16}"
RECORD_SIZE="${RECORD_SIZE:-200}"
FLUSH_FREQUENCY="${FLUSH_FREQUENCY:-20ms}"
AUTO_FLUSH_BATCH_SIZE="$((900000 / RECORD_SIZE))"
if [[ "${AUTO_FLUSH_BATCH_SIZE}" -lt 100 ]]; then
  AUTO_FLUSH_BATCH_SIZE=100
fi
FLUSH_BATCH_SIZE="${FLUSH_BATCH_SIZE:-${AUTO_FLUSH_BATCH_SIZE}}"
BUFFER_SIZE="${BUFFER_SIZE:-200000}"
MAX_MESSAGE_BYTES="${MAX_MESSAGE_BYTES:-1048576}"
RUN_ID="$(date +%s)"
SOURCE_TOPIC="kaf-relay-bench-${RUN_ID}"
DESTINATION_TOPIC="kaf-relay-bench-replica-${RUN_ID}"
CONFIG_FILE="${ROOT_DIR}/target/kaf-relay-bench-${RUN_ID}.toml"
LOG_FILE="${ROOT_DIR}/target/kaf-relay-bench-${RUN_ID}.log"
PRODUCER_RESULTS_FILE="${ROOT_DIR}/target/kaf-relay-bench-${RUN_ID}-producer.txt"
KAF_RELAY_PID=""

cleanup() {
  if [[ -n "${KAF_RELAY_PID}" ]] && kill -0 "${KAF_RELAY_PID}" 2>/dev/null; then
    kill "${KAF_RELAY_PID}" 2>/dev/null || true
    wait "${KAF_RELAY_PID}" 2>/dev/null || true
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

wait_for_kaf_relay_exit() {
  for _ in $(seq 1 300); do
    if [[ -n "${KAF_RELAY_PID}" ]] && ! kill -0 "${KAF_RELAY_PID}" 2>/dev/null; then
      if ! wait "${KAF_RELAY_PID}"; then
        echo "kaf-relay exited with an error" >&2
        [[ -f "${LOG_FILE}" ]] && cat "${LOG_FILE}" >&2
        return 1
      fi
      KAF_RELAY_PID=""
      return 0
    fi
    sleep 1
  done

  echo "Timed out waiting for kaf-relay to finish" >&2
  [[ -f "${LOG_FILE}" ]] && cat "${LOG_FILE}" >&2
  return 1
}

trap cleanup EXIT

if [[ ! -d "${KAF_RELAY_DIR}" ]]; then
  echo "kaf-relay repo not found at ${KAF_RELAY_DIR}" >&2
  exit 1
fi

mkdir -p "${ROOT_DIR}/target"

cat > "${CONFIG_FILE}" <<EOF
[app]
log_level = "warn"
metrics_server_addr = ":0"

[source_pool]
initial_offset = "start"
healthcheck_interval = "30s"
offset_lag_threshold = 1000000
max_retries = -1
backoff_enable = true
backoff_min = "100ms"
backoff_max = "1s"
request_timeout = "100ms"
randomize_initial = false

[[sources]]
name = "source"
servers = ["localhost:29092"]
session_timeout = "30s"
enable_auth = false
enable_tls = false
enable_log = false

[target]
name = "destination"
servers = ["localhost:39092"]
enable_log = false
enable_auth = false
enable_idempotency = false
commit_ack_type = "leader"
flush_frequency = "${FLUSH_FREQUENCY}"
session_timeout = "30s"
enable_tls = false
max_retries = -1
flush_batch_size = ${FLUSH_BATCH_SIZE}
batch_size = ${FLUSH_BATCH_SIZE}
buffer_size = ${BUFFER_SIZE}
max_message_bytes = ${MAX_MESSAGE_BYTES}
compression = "none"
backoff_enable = true
backoff_min = "100ms"
backoff_max = "1s"
request_timeout = "100ms"
EOF

docker compose -f "${COMPOSE_FILE}" up -d

wait_for_kafka source-kafka source-kafka:9092
wait_for_kafka destination-kafka destination-kafka:9092

docker exec source-kafka "${KAFKA_BIN}/kafka-topics.sh" --bootstrap-server source-kafka:9092 --create --if-not-exists --topic "${SOURCE_TOPIC}" --partitions "${PARTITION_COUNT}" --replication-factor 1 >/dev/null
docker exec destination-kafka "${KAFKA_BIN}/kafka-topics.sh" --bootstrap-server destination-kafka:9092 --create --if-not-exists --topic "${DESTINATION_TOPIC}" --partitions "${PARTITION_COUNT}" --replication-factor 1 >/dev/null

(cd "${KAF_RELAY_DIR}" && go build -o kaf-relay.bin . >/dev/null)

START_NS="$(monotonic_ns)"
docker exec source-kafka "${KAFKA_BIN}/kafka-producer-perf-test.sh" --topic "${SOURCE_TOPIC}" --num-records "${MESSAGE_COUNT}" --throughput -1 --record-size "${RECORD_SIZE}" --producer-props bootstrap.servers=source-kafka:9092 acks=1 linger.ms=20 batch.size=262144 buffer.memory=134217728 compression.type=none >"${PRODUCER_RESULTS_FILE}"
PRELOAD_DONE_NS="$(monotonic_ns)"
wait_for_topic_count source-kafka source-kafka:9092 "${SOURCE_TOPIC}" "${MESSAGE_COUNT}"

KAF_RELAY_START_NS="$(monotonic_ns)"
"${KAF_RELAY_DIR}/kaf-relay.bin" --config "${CONFIG_FILE}" --mode single --stop-at-end --topic "${SOURCE_TOPIC}:${DESTINATION_TOPIC}" >"${LOG_FILE}" 2>&1 &
KAF_RELAY_PID="$!"
wait_for_kaf_relay_exit
KAF_RELAY_END_NS="$(monotonic_ns)"
wait_for_topic_count destination-kafka destination-kafka:9092 "${DESTINATION_TOPIC}" "${MESSAGE_COUNT}"

PRELOAD_DURATION_NS="$((PRELOAD_DONE_NS - START_NS))"
KAF_RELAY_DURATION_NS="$((KAF_RELAY_END_NS - KAF_RELAY_START_NS))"

echo "kaf-relay benchmark passed"
echo "- message count: ${MESSAGE_COUNT}"
echo "- partitions: ${PARTITION_COUNT}"
echo "- record size (bytes): ${RECORD_SIZE}"
echo "- flush frequency: ${FLUSH_FREQUENCY}"
echo "- source topic: ${SOURCE_TOPIC}"
echo "- destination topic: ${DESTINATION_TOPIC}"
echo "- source preload duration (s): $(format_seconds "${PRELOAD_DURATION_NS}")"
echo "- kaf-relay drain duration (s): $(format_seconds "${KAF_RELAY_DURATION_NS}")"
echo "- kaf-relay drain throughput (msg/s): $(format_rate "${MESSAGE_COUNT}" "${KAF_RELAY_DURATION_NS}")"
echo "- kaf-relay binary: ${KAF_RELAY_DIR}/kaf-relay.bin"
echo "- producer perf log: ${PRODUCER_RESULTS_FILE}"
echo "- kaf-relay log: ${LOG_FILE}"
