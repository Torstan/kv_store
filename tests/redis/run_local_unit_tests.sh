#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
SERVER="${1:-${ROOT}/build/kvstore_server}"
HOST="127.0.0.1"

if [[ ! -x "${SERVER}" ]]; then
  echo "kvstore_server binary not found or not executable: ${SERVER}" >&2
  exit 2
fi

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/kvstore_redis_unit.XXXXXX")"
TMP_DB="${TMP_DIR}/db"
SERVER_LOG="${TMP_DIR}/server.log"
SERVER_PID=""

cleanup() {
  if [[ -n "${SERVER_PID}" ]]; then
    kill -TERM "${SERVER_PID}" 2>/dev/null || true
    wait "${SERVER_PID}" 2>/dev/null || true
  fi
  rm -rf "${TMP_DIR}"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

"${SERVER}" --host "${HOST}" --port 0 --db-path "${TMP_DB}" \
  --io-threads 2 --rocksdb-threads 4 >"${SERVER_LOG}" 2>&1 &
SERVER_PID=$!

PORT=""
for ((attempt=0; attempt<100; attempt++)); do
  if ! kill -0 "${SERVER_PID}" 2>/dev/null; then
    echo "kvstore_server exited before opening a listening port:" >&2
    cat "${SERVER_LOG}" >&2 || true
    SERVER_PID=""
    exit 1
  fi
  PORT="$(sed -n 's/^kvstore_server listening on [^:]*:\([0-9][0-9]*\) .*/\1/p' "${SERVER_LOG}" | head -n 1)"
  if [[ -n "${PORT}" ]]; then
    break
  fi
  sleep 0.1
done

if [[ -z "${PORT}" ]]; then
  echo "timed out waiting for kvstore_server to open a listening port:" >&2
  cat "${SERVER_LOG}" >&2 || true
  exit 1
fi

bash "${ROOT}/tests/redis/run_unit_tests.sh" "${HOST}" "${PORT}"

kill -TERM "${SERVER_PID}" 2>/dev/null || true
if ! wait "${SERVER_PID}"; then
  echo "kvstore_server exited with non-zero status on shutdown:" >&2
  cat "${SERVER_LOG}" >&2 || true
  SERVER_PID=""
  exit 1
fi
SERVER_PID=""
