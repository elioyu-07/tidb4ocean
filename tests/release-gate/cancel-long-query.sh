#!/usr/bin/env bash
set -Eeuo pipefail

# Cancel a deliberately long-running external query through a second SQL
# connection. The query must return no partial result and must report the
# server's interruption error.
: "${CANCELLATION_TABLE:?CANCELLATION_TABLE must name a populated external table}"
MYSQL=(mysql --protocol=tcp -h 127.0.0.1 -P "${LAKE_TIDB_PORT:-4000}" -uroot)
QUERY=${CANCELLATION_SQL:-"SELECT SUM(id) FROM ${CANCELLATION_TABLE} WHERE id >= 0 AND SLEEP(0.00002)=0;"}
OUTPUT=$(mktemp)
ERRORS=$(mktemp)
trap 'rm -f "$OUTPUT" "$ERRORS"' EXIT

"${MYSQL[@]}" -e "$QUERY" >"$OUTPUT" 2>"$ERRORS" &
query_pid=$!
query_id=""
for _ in $(seq 1 100); do
  query_id=$("${MYSQL[@]}" -N -B -e \
    "SELECT ID FROM information_schema.processlist WHERE COMMAND='Query' AND ID <> CONNECTION_ID() AND INFO LIKE '%${CANCELLATION_TABLE}%' ORDER BY TIME DESC LIMIT 1;" \
    2>/dev/null | head -1 || true)
  if [[ -n "$query_id" ]]; then
    break
  fi
  sleep 0.1
done
if [[ -z "$query_id" ]]; then
  kill "$query_pid" 2>/dev/null || true
  wait "$query_pid" 2>/dev/null || true
  echo "cancellation query was not observed in processlist" >&2
  exit 1
fi

sleep "${CANCELLATION_KILL_DELAY_SECONDS:-1}"
"${MYSQL[@]}" -e "KILL QUERY ${query_id};" >/dev/null 2>&1 || true
set +e
wait "$query_pid"
query_rc=$?
set -e

if (( query_rc == 0 )); then
  echo 'cancellation query completed instead of being interrupted' >&2
  exit 1
fi
if ! grep -Eiq 'interrupted|query execution was interrupted|context canceled|context cancelled|1317' "$ERRORS"; then
  echo "cancellation returned an unexpected error: $(cat "$ERRORS")" >&2
  exit 1
fi
if [[ -s "$OUTPUT" ]]; then
  echo "cancellation produced a partial result: $(cat "$OUTPUT")" >&2
  exit 1
fi

echo "cancellation passed: query ${query_id} interrupted without a result"
