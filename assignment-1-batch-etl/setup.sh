#!/usr/bin/env bash
set -euo pipefail

# Always resolve paths relative to this script, regardless of caller's cwd
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "${SCRIPT_DIR}"

PYTHON_BIN="${PYTHON_BIN:-python3}"
DATA_DIR="${SCRIPT_DIR}/data"
LOGS_DIR="${SCRIPT_DIR}/logs"
VENV_DIR="${SCRIPT_DIR}/.venv"

TLC_BASE_URL="https://d37ci6vzurychx.cloudfront.net/trip-data"
ZONE_LOOKUP_URL="https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"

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

echo "Using $("${PYTHON_BIN}" --version)"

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

echo "=== [4/5] Starting PostgreSQL container ==="
docker compose --env-file .env up -d --wait

echo "=== [5/5] Downloading NYC Yellow Taxi datasets ==="
mkdir -p "${DATA_DIR}" "${LOGS_DIR}"

download_file() {
  local url="$1"
  local dest="$2"
  local tmp="${dest}.part"

  if [[ -s "${dest}" ]]; then
    echo "Already downloaded (skipping): $(basename "${dest}")"
    return 0
  fi

  echo "Downloading: ${url}"
  if ! curl --fail --silent --show-error --location --retry 3 --retry-delay 2 \
    --output "${tmp}" "${url}"; then
    rm -f "${tmp}"
    echo "ERROR: Failed to download ${url}" >&2
    return 1
  fi

  if [[ ! -s "${tmp}" ]]; then
    rm -f "${tmp}"
    echo "ERROR: Downloaded file is empty: ${url}" >&2
    return 1
  fi

  mv "${tmp}" "${dest}"
  echo "Saved: $(basename "${dest}") ($(du -h "${dest}" | cut -f1))"
}

# Download zone lookup CSV so IDs can be mapped to borough/zone names
download_file "${ZONE_LOOKUP_URL}" "${DATA_DIR}/taxi_zone_lookup.csv"

# Download requested monthly Parquet files
IFS=' ' read -r -a MONTHS <<< "${TAXI_MONTHS}"
for month in "${MONTHS[@]}"; do
  file_name="yellow_tripdata_${month}.parquet"
  download_file "${TLC_BASE_URL}/${file_name}" "${DATA_DIR}/${file_name}"
done

echo ""
echo "Setup complete!"
echo "  Virtual env : source assignment-1-batch-etl/.venv/bin/activate"
echo "  PostgreSQL  : ${POSTGRES_HOST}:${POSTGRES_PORT}/${POSTGRES_DB}"
echo "  Data folder : ${DATA_DIR}"