#!/usr/bin/env bash
set -Eeuo pipefail

IMAGE=${ICEBERG_REST_IMAGE:-apache/iceberg-rest-fixture:local}
SRC=${ICEBERG_SRC_DIR:-${TMPDIR:-/tmp}/iceberg-src}
REF=${ICEBERG_REF:-main}
BUILD_DIR=$(mktemp -d)
GRADLE_DIR=${GRADLE_DIR:-${TMPDIR:-/tmp}/gradle-8.14.9}
trap 'rm -rf "$BUILD_DIR"' EXIT

if [[ ! -d "$SRC/.git" ]]; then
  git clone --depth 1 --branch "$REF" https://github.com/apache/iceberg.git "$SRC"
fi

if [[ -n "${GRADLE_BIN:-}" && -x "$GRADLE_BIN" ]]; then
  :
elif command -v gradle >/dev/null 2>&1; then
  GRADLE_BIN=$(command -v gradle)
elif [[ -x "$GRADLE_DIR/bin/gradle" ]]; then
  GRADLE_BIN="$GRADLE_DIR/bin/gradle"
else
  archive=${TMPDIR:-/tmp}/gradle-8.14.9-bin.zip
  curl -fL --retry 3 -o "$archive" https://github.com/gradle/gradle-distributions/releases/download/v8.14.9/gradle-8.14.9-bin.zip
  unzip -q -o "$archive" -d "${TMPDIR:-/tmp}"
  GRADLE_BIN="$GRADLE_DIR/bin/gradle"
fi

JAVA_HOME=${JAVA_HOME:-}
if [[ -z "$JAVA_HOME" ]]; then
  for candidate in /usr/lib/jvm/java-21-openjdk /usr/lib/jvm/java-21; do
    if [[ -x "$candidate/bin/java" ]]; then JAVA_HOME=$candidate; break; fi
  done
fi
if [[ -z "$JAVA_HOME" ]]; then
  echo 'Java 21 is required to build the Iceberg REST fixture' >&2
  exit 1
fi

(cd "$SRC" && JAVA_HOME="$JAVA_HOME" "$GRADLE_BIN" :iceberg-open-api:stageRESTFixtureRuntime --no-daemon)
mkdir -p "$BUILD_DIR/libs"
cp "$SRC"/open-api/build/rest-fixture-runtime/*.jar "$BUILD_DIR/libs/"
cat >"$BUILD_DIR/Dockerfile" <<'EOF'
FROM cgr.dev/chainguard/jre:latest
WORKDIR /usr/lib/iceberg-rest
COPY libs/ /usr/lib/iceberg-rest/libs/
ENV CATALOG_CATALOG__IMPL=org.apache.iceberg.jdbc.JdbcCatalog
ENV CATALOG_URI=jdbc:sqlite:/tmp/iceberg_catalog.db?journal_mode=WAL
ENV CATALOG_JDBC_USER=user
ENV CATALOG_JDBC_PASSWORD=password
ENV CATALOG_JDBC_STRICT__MODE=true
ENV CATALOG_REST_PORT=8181
EXPOSE 8181
ENTRYPOINT ["java", "-cp", "libs/*", "org.apache.iceberg.rest.RESTCatalogServer"]
EOF
docker build -t "$IMAGE" "$BUILD_DIR"
echo "built $IMAGE"
