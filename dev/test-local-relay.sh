#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEV_DIR="${ROOT_DIR}/dev"
COMPOSE_FILE="${DEV_DIR}/docker-compose.yml"
KAFKA_BIN="/opt/kafka/bin"
RUN_ID="$(date +%s)"
SOURCE_TOPIC="orders-${RUN_ID}"
DESTINATION_TOPIC="orders-replica-${RUN_ID}"
CONFIG_FILE="${ROOT_DIR}/target/hermes-smoke-${RUN_ID}.toml"
OFFSET_FILE="${ROOT_DIR}/target/hermes-smoke-${RUN_ID}-offsets.json"
LOG_FILE="${ROOT_DIR}/target/hermes-smoke-${RUN_ID}.log"
MESSAGE="hello-from-hermes-${RUN_ID}"
HERMES_PID=""

cleanup() {
  if [[ -n "${HERMES_PID}" ]] && kill -0 "${HERMES_PID}" 2>/dev/null; then
    kill "${HERMES_PID}" 2>/dev/null || true
    wait "${HERMES_PID}" 2>/dev/null || true
  fi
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

wait_for_log() {
  local pattern="$1"

  for _ in $(seq 1 60); do
    if [[ -f "${LOG_FILE}" ]] && grep -q "${pattern}" "${LOG_FILE}"; then
      return 0
    fi
    if [[ -n "${HERMES_PID}" ]] && ! kill -0 "${HERMES_PID}" 2>/dev/null; then
      echo "Hermes exited before the relay was ready" >&2
      [[ -f "${LOG_FILE}" ]] && cat "${LOG_FILE}" >&2
      return 1
    fi
    sleep 1
  done

  echo "Timed out waiting for Hermes to become ready" >&2
  [[ -f "${LOG_FILE}" ]] && cat "${LOG_FILE}" >&2
  return 1
}

trap cleanup EXIT

mkdir -p "${ROOT_DIR}/target"

cat > "${CONFIG_FILE}" <<EOF
[relay]
offset_file = "${OFFSET_FILE}"
flush_offsets_every_ms = 1000
max_in_flight_per_partition = 1024
max_in_flight_bytes = 67108864
client_id = "hermes-smoke"
retry_backoff_ms = 500
metadata_timeout_ms = 10000
queue_timeout_ms = 30000

[source]
bootstrap_servers = "localhost:29092"

[destination]
bootstrap_servers = "localhost:39092"

[destination.properties]
"linger.ms" = "20"
"batch.num.messages" = "10000"

[[topics]]
name = "smoke-test"
source_topic = "${SOURCE_TOPIC}"
destination_topic = "${DESTINATION_TOPIC}"
initial_offset = "earliest"
EOF

docker compose -f "${COMPOSE_FILE}" up -d

wait_for_kafka source-kafka source-kafka:9092
wait_for_kafka destination-kafka destination-kafka:9092

docker exec source-kafka "${KAFKA_BIN}/kafka-topics.sh" --bootstrap-server source-kafka:9092 --create --if-not-exists --topic "${SOURCE_TOPIC}" --partitions 1 --replication-factor 1 >/dev/null
docker exec destination-kafka "${KAFKA_BIN}/kafka-topics.sh" --bootstrap-server destination-kafka:9092 --create --if-not-exists --topic "${DESTINATION_TOPIC}" --partitions 1 --replication-factor 1 >/dev/null

cargo build >/dev/null
"${ROOT_DIR}/target/debug/hermes" --config "${CONFIG_FILE}" >"${LOG_FILE}" 2>&1 &
HERMES_PID="$!"

wait_for_log "starting partition relay"

printf '%s\n' "${MESSAGE}" | docker exec -i source-kafka "${KAFKA_BIN}/kafka-console-producer.sh" --bootstrap-server source-kafka:9092 --topic "${SOURCE_TOPIC}" >/dev/null

RECEIVED_MESSAGE="$(docker exec destination-kafka "${KAFKA_BIN}/kafka-console-consumer.sh" --bootstrap-server destination-kafka:9092 --topic "${DESTINATION_TOPIC}" --from-beginning --max-messages 1 --timeout-ms 20000)"

if [[ "${RECEIVED_MESSAGE}" != "${MESSAGE}" ]]; then
  echo "Relay test failed: expected '${MESSAGE}', got '${RECEIVED_MESSAGE}'" >&2
  [[ -f "${LOG_FILE}" ]] && cat "${LOG_FILE}" >&2
  exit 1
fi

if [[ ! -f "${OFFSET_FILE}" ]]; then
  echo "Relay test failed: offset file was not written" >&2
  [[ -f "${LOG_FILE}" ]] && cat "${LOG_FILE}" >&2
  exit 1
fi

echo "Relay smoke test passed"
echo "- source topic: ${SOURCE_TOPIC}"
echo "- destination topic: ${DESTINATION_TOPIC}"
echo "- relayed message: ${MESSAGE}"
echo "- Hermes log: ${LOG_FILE}"
