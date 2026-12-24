#!/usr/bin/env bash
set -Eeuo pipefail

ROOT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
COMPOSE_FILE=${COMPOSE_FILE:-"${ROOT_DIR}/docker-compose.yml"}
PROJECT_NAME=${COMPOSE_PROJECT_NAME:-tidb4ocean-release-gate}

compose() {
  if docker compose version >/dev/null 2>&1; then
    docker compose -p "$PROJECT_NAME" -f "$COMPOSE_FILE" "$@"
  elif command -v docker-compose >/dev/null 2>&1; then
    docker-compose -p "$PROJECT_NAME" -f "$COMPOSE_FILE" "$@"
  else
    cat >&2 <<'EOF'
docker compose is required for the real-environment release gate.
Install Docker Compose v2 (or docker-compose) and re-run this command.
The repository stack is in tests/release-gate/docker-compose.yml.
EOF
    return 127
  fi
}

wait_for_mysql() {
  local port=$1
  local deadline=$((SECONDS + ${RELEASE_GATE_TIMEOUT_SECONDS:-180}))
  while (( SECONDS < deadline )); do
    if mysql --protocol=tcp -h 127.0.0.1 -P "$port" -uroot -e 'SELECT 1' >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  echo "TiDB on port ${port} did not become ready" >&2
  return 1
}

wait_for_http() {
  local url=$1
  local deadline=$((SECONDS + ${RELEASE_GATE_TIMEOUT_SECONDS:-180}))
  while (( SECONDS < deadline )); do
    if curl --fail --silent "$url" >/dev/null; then
      return 0
    fi
    sleep 2
  done
  echo "HTTP endpoint ${url} did not become ready" >&2
  return 1
}

bootstrap_minio() {
  if ! command -v mc >/dev/null 2>&1; then
    echo "mc is required on the host to upload release fixtures" >&2
    return 1
  fi
  local endpoint="http://127.0.0.1:${MINIO_PORT:-9000}"
  mc alias set "$PROJECT_NAME" "$endpoint" "${S3_ACCESS_KEY:-minioadmin}" "${S3_SECRET_KEY:-minioadmin}" >/dev/null
  mc mb --ignore-existing "$PROJECT_NAME/${S3_BUCKET:-warehouse}" >/dev/null
  if find "${ROOT_DIR}/fixtures" -type f -print -quit 2>/dev/null | grep -q .; then
    mc cp --recursive "${ROOT_DIR}/fixtures/" "$PROJECT_NAME/${S3_BUCKET:-warehouse}/"
  fi
}

health() {
  compose ps
  wait_for_http "http://127.0.0.1:${MINIO_PORT:-9000}/minio/health/live"
  curl --fail --silent "http://127.0.0.1:${ICEBERG_REST_PORT:-8181}/v1/config" >/dev/null
  wait_for_mysql "${LAKE_TIDB_PORT:-4000}"
  wait_for_mysql "${NATIVE_TIDB_PORT:-4001}"
  echo "release-gate services are healthy"
}

e2e() {
  health
  if [[ -z "${EXTERNAL_CATALOG_DDL:-}" || "${EXTERNAL_CATALOG_DDL}" != *"CREATE EXTERNAL CATALOG"* ]]; then
    echo 'C7 requires Catalog-native EXTERNAL_CATALOG_DDL (CREATE EXTERNAL CATALOG ...)' >&2
    return 1
  fi
  local config
  config=$(curl --fail --silent "http://127.0.0.1:${ICEBERG_REST_PORT:-8181}/v1/config")
  if [[ "$config" != *'defaults'* && "$config" != *'overrides'* ]]; then
    echo 'Iceberg REST Catalog config response is missing defaults/overrides' >&2
    return 1
  fi
  if [[ ! -x "${ROOT_DIR}/acceptance.sh" ]]; then
    echo "acceptance.sh is missing or not executable" >&2
    return 1
  fi
  "${ROOT_DIR}/acceptance.sh"
}

case "${1:-}" in
  up)
    compose up -d minio
    wait_for_http "http://127.0.0.1:${MINIO_PORT:-9000}/minio/health/live"
    bootstrap_minio
    compose up -d iceberg-rest lake-tidb native-tidb
    health
    ;;
  down)
    compose down --volumes --remove-orphans
    ;;
  logs)
    compose logs --tail="${LOG_LINES:-200}" "${@:2}"
    ;;
  health)
    health
    ;;
  e2e)
    e2e
    ;;
  *)
    echo "usage: $0 {up|down|logs|health|e2e}" >&2
    exit 2
    ;;
esac
