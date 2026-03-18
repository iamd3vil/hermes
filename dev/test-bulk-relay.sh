#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEV_DIR="${ROOT_DIR}/dev"
COMPOSE_FILE="${DEV_DIR}/docker-compose.yml"
KAFKA_BIN="/opt/kafka/bin"
MESSAGE_COUNT="${MESSAGE_COUNT:-10000}"
RUN_ID="$(date +%s)"
SOURCE_TOPIC="bulk-${RUN_ID}"
DESTINATION_TOPIC="bulk-replica-${RUN_ID}"
CONFIG_FILE="${ROOT_DIR}/target/hermes-bulk-${RUN_ID}.toml"
OFFSET_FILE="${ROOT_DIR}/target/hermes-bulk-${RUN_ID}-offsets.json"
LOG_FILE="${ROOT_DIR}/target/hermes-bulk-${RUN_ID}.log"
INPUT_FILE="${ROOT_DIR}/target/hermes-bulk-${RUN_ID}-input.txt"
OUTPUT_FILE="${ROOT_DIR}/target/hermes-bulk-${RUN_ID}-output.txt"
OUTPUT_TMP_FILE="${OUTPUT_FILE}.tmp"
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

wait_for_relay_output() {
  local expected_count="$1"

  for _ in $(seq 1 60); do
    kaf -b localhost:39092 consume "${DESTINATION_TOPIC}" --offset oldest --limit-messages "${expected_count}" --output raw >"${OUTPUT_TMP_FILE}"

    local received_count
    received_count="$(python3 -c 'import pathlib, sys; print(sum(1 for _ in pathlib.Path(sys.argv[1]).open()))' "${OUTPUT_TMP_FILE}")"

    if [[ "${received_count}" == "${expected_count}" ]]; then
      mv "${OUTPUT_TMP_FILE}" "${OUTPUT_FILE}"
      return 0
    fi

    sleep 2
  done

  [[ -f "${OUTPUT_TMP_FILE}" ]] && mv "${OUTPUT_TMP_FILE}" "${OUTPUT_FILE}"
  echo "Timed out waiting for ${expected_count} relayed messages" >&2
  return 1
}

trap cleanup EXIT

command -v kaf >/dev/null 2>&1 || {
  echo "kaf is required for this test" >&2
  exit 1
}

mkdir -p "${ROOT_DIR}/target"

python3 -c 'import pathlib, sys; count = int(sys.argv[2]); path = pathlib.Path(sys.argv[1]); path.write_text("".join(f"bulk-message-{i:05d}\n" for i in range(count)))' "${INPUT_FILE}" "${MESSAGE_COUNT}"

cat > "${CONFIG_FILE}" <<EOF
[relay]
offset_file = "${OFFSET_FILE}"
flush_offsets_every_ms = 1000
max_in_flight_per_partition = 4096
max_in_flight_bytes = 134217728
client_id = "hermes-bulk"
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
name = "bulk-test"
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

kaf -b localhost:29092 produce "${SOURCE_TOPIC}" < "${INPUT_FILE}" >/dev/null

wait_for_relay_output "${MESSAGE_COUNT}"

if ! cmp -s "${INPUT_FILE}" "${OUTPUT_FILE}"; then
  echo "Relay test failed: destination payload does not match source payload" >&2
  [[ -f "${LOG_FILE}" ]] && cat "${LOG_FILE}" >&2
  exit 1
fi

if [[ ! -f "${OFFSET_FILE}" ]]; then
  echo "Relay test failed: offset file was not written" >&2
  [[ -f "${LOG_FILE}" ]] && cat "${LOG_FILE}" >&2
  exit 1
fi

echo "Relay bulk test passed"
echo "- message count: ${MESSAGE_COUNT}"
echo "- source topic: ${SOURCE_TOPIC}"
echo "- destination topic: ${DESTINATION_TOPIC}"
echo "- input file: ${INPUT_FILE}"
echo "- output file: ${OUTPUT_FILE}"
echo "- Hermes log: ${LOG_FILE}"
