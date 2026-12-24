#!/usr/bin/env bash
set -Eeuo pipefail

ROOT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
IMAGE=${TIDB_IMAGE:-tidb4ocean/tidb:local}
BUILD_DIR=$(mktemp -d)
trap 'rm -rf "$BUILD_DIR"' EXIT

echo "building TiDB binary from ${ROOT_DIR}"
(cd "$ROOT_DIR" && go build -o "$BUILD_DIR/tidb-server" ./cmd/tidb-server)
cat >"$BUILD_DIR/Dockerfile" <<'EOF'
FROM cgr.dev/chainguard/glibc-dynamic:latest
COPY tidb-server /usr/local/bin/tidb-server
USER 0
ENTRYPOINT ["/usr/local/bin/tidb-server"]
EOF
docker build -t "$IMAGE" "$BUILD_DIR"
echo "built $IMAGE"
