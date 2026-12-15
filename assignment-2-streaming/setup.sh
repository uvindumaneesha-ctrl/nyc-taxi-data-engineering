#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "${SCRIPT_DIR}"

PYTHON_BIN="${PYTHON_BIN:-python3}"
VENV_DIR="${SCRIPT_DIR}/.venv"
DATA_DIR="${SCRIPT_DIR}/data"
LOGS_DIR="${SCRIPT_DIR}/logs"
A1_DATA_DIR="${SCRIPT_DIR}/../assignment-1-batch-etl/data"
TLC_BASE_URL="https://d37ci6vzurychx.cloudfront.net/trip-data"

echo "=== [1/5] Loading configuration ==="
if [[ ! -f ".env" ]]; then
  cp .env.example .env
  echo "Created .env from .env.example"
fi

set -a
# shellcheck disable=SC1091
source .env
set +a

echo "=== [2/5] Checking prerequisites ==="
for cmd in docker curl "${PYTHON_BIN}"; do
  if ! command -v "${cmd}" >/dev/null 2>&1; then
    echo "ERROR: Required command not found: ${cmd}" >&2
    exit 1
  fi
done

if ! docker info >/dev/null 2>&1; then
  echo "ERROR: Docker daemon is not running or current user lacks permission." >&2
  exit 1
fi

if ! "${PYTHON_BIN}" -c 'import sys; raise SystemExit(0 if sys.version_info >= (3, 10) else 1)'; then
  echo "ERROR: Python 3.10+ is required. Found: $("${PYTHON_BIN}" --version)" >&2
  exit 1
fi

echo "=== [3/5] Setting up Python virtual environment & dependencies ==="
if [[ ! -d "${VENV_DIR}" ]]; then
  "${PYTHON_BIN}" -m venv "${VENV_DIR}"
  echo "Created virtual environment at ${VENV_DIR}"
else
  echo "Virtual environment already exists at ${VENV_DIR} (reusing)"
fi

# shellcheck disable=SC1091
source "${VENV_DIR}/bin/activate"
python -m pip install --upgrade pip
pip install -r "${SCRIPT_DIR}/requirements.txt"

echo "=== [4/5] Preparing NYC Taxi Parquet source data ==="
mkdir -p "${DATA_DIR}" "${LOGS_DIR}"
PARQUET_DEST="${DATA_DIR}/${SOURCE_PARQUET_FILE}"
A1_PARQUET="${A1_DATA_DIR}/${SOURCE_PARQUET_FILE}"

if [[ -s "${PARQUET_DEST}" ]]; then
  echo "Source file ready (skipping): ${PARQUET_DEST}"
elif [[ -s "${A1_PARQUET}" ]]; then
  ln -sf "${A1_PARQUET}" "${PARQUET_DEST}"
  echo "Linked existing Assignment 1 Parquet file -> ${PARQUET_DEST}"
else
  TMP_FILE="${PARQUET_DEST}.part"
  URL="${TLC_BASE_URL}/${SOURCE_PARQUET_FILE}"
  echo "Downloading ${URL}..."
  if ! curl --fail --silent --show-error --location --retry 3 --retry-delay 2 \
    --output "${TMP_FILE}" "${URL}"; then
    rm -f "${TMP_FILE}"
    echo "ERROR: Failed to download ${URL}" >&2
    exit 1
  fi
  mv "${TMP_FILE}" "${PARQUET_DEST}"
  echo "Downloaded: ${PARQUET_DEST}"
fi

echo "=== [5/5] Starting 3-broker Kafka cluster & TimescaleDB ==="
docker compose --env-file .env up -d --wait

echo ""
echo "Kafka topic initialization logs:"
docker logs taxi_kafka_init

echo ""
echo "Assignment 2 infrastructure ready!"
echo "  Virtual env    : source assignment-2-streaming/.venv/bin/activate"
echo "  Kafka brokers  : ${KAFKA_BOOTSTRAP_SERVERS}"
echo "  Kafka topic    : ${KAFKA_TOPIC} (${KAFKA_PARTITIONS} partitions, RF=${KAFKA_REPLICATION_FACTOR})"
echo "  TimescaleDB    : ${TIMESCALE_HOST}:${TIMESCALE_PORT}/${TIMESCALE_DB}"