#!/usr/bin/env bash
set -euo pipefail

# OLAP-демо: принудительный spill в colstore, scan/WHERE/ORDER BY,
# GROUP BY с COUNT/SUM/MIN/MAX/AVG и показ файлов сегментов.
#
# Запуск:
#   ./scripts/demo-olap.sh
#   SKIP_DOCKER=1 BASE_URL=http://localhost:18080 ./scripts/demo-olap.sh
#
# Для демонстрации spill rowstore ограничен 1 KB и watermark 0.5.
# Скрипт поднимает отдельный compose project и отдельный volume.

PROJECT="${PROJECT:-htap-olap-demo}"
DB_PORT="${DB_PORT:-18080}"
DEBUG_PORT="${DEBUG_PORT:-15005}"
SKIP_DOCKER="${SKIP_DOCKER:-0}"
BASE_URL="${BASE_URL:-http://localhost:${DB_PORT}}"
export ROWSTORE_LIMIT_BYTES="${ROWSTORE_LIMIT_BYTES:-1024}"
export SPILL_THRESHOLD="${SPILL_THRESHOLD:-0.5}"

command -v curl >/dev/null 2>&1 || { echo "curl is required" >&2; exit 1; }

section() { printf '\n=== %s ===\n' "$1"; }

wait_db() {
  for _ in $(seq 1 90); do
    code=$(curl -s -o /dev/null -w '%{http_code}' \
      -X POST -H 'Content-Type: text/plain' --data 'BROKEN' "$BASE_URL/sql" || true)
    if [ "$code" != "000" ]; then return 0; fi
    sleep 1
  done
  echo "DB is not ready at $BASE_URL" >&2
  if [ "$SKIP_DOCKER" != "1" ]; then
    docker compose -p "$PROJECT" logs db || true
  fi
  exit 1
}

sql() {
  local body="$1" tmp code
  tmp="$(mktemp)"
  code=$(curl -sS -o "$tmp" -w '%{http_code}' \
    -X POST -H 'Content-Type: text/plain' --data "$body" "$BASE_URL/sql")
  cat "$tmp"; echo
  rm -f "$tmp"
  if [ "$code" != "200" ]; then
    echo "SQL failed HTTP $code: $body" >&2
    exit 1
  fi
}

sql_quiet() {
  local body="$1" code
  code=$(curl -sS -o /dev/null -w '%{http_code}' \
    -X POST -H 'Content-Type: text/plain' --data "$body" "$BASE_URL/sql")
  if [ "$code" != "200" ]; then
    echo "SQL failed HTTP $code: $body" >&2
    exit 1
  fi
}

if [ "$SKIP_DOCKER" != "1" ]; then
  command -v docker >/dev/null 2>&1 || { echo "docker is required" >&2; exit 1; }
  docker compose -p "$PROJECT" down -v --remove-orphans >/dev/null 2>&1 || true
  DB_PORT="$DB_PORT" DEBUG_PORT="$DEBUG_PORT" \
    ROWSTORE_LIMIT_BYTES="$ROWSTORE_LIMIT_BYTES" SPILL_THRESHOLD="$SPILL_THRESHOLD" \
    docker compose -p "$PROJECT" up -d --build
fi
wait_db

section "CONFIG"
echo "ROWSTORE_LIMIT_BYTES=$ROWSTORE_LIMIT_BYTES (маленький лимит → spill)"
echo "SPILL_THRESHOLD=$SPILL_THRESHOLD"

section "DDL"
sql "CREATE TABLE events (id INT PK, category STRING, amount INT)"

section "LOAD: 200 rows (each triggers spill under 1 KB rowstore)"
for i in $(seq 1 200); do
  category="cat$((i % 10))"
  amount=$((i % 100))
  sql_quiet "INSERT INTO events VALUES ($i, '$category', $amount)"
done
echo "inserted 200 rows"

section "OLAP: COUNT"
sql "SELECT COUNT(*) FROM events"

section "OLAP: GROUP BY + aggregates"
sql "SELECT category, COUNT(*), SUM(amount), MIN(amount), MAX(amount), AVG(amount) FROM events GROUP BY category ORDER BY category ASC"

section "OLAP: filtered scan + ORDER BY"
sql "SELECT id, category, amount FROM events WHERE amount > 95 ORDER BY amount DESC"

section "OLAP: filter + COUNT"
sql "SELECT COUNT(*) FROM events WHERE category = 'cat3'"

if [ "$SKIP_DOCKER" != "1" ]; then
  section "STORAGE: segment files in colstore"
  docker compose -p "$PROJECT" exec -T db sh -c \
    'echo "/data/columns/events:"; ls -l /data/columns/events; du -sh /data/columns/events'
else
  section "STORAGE"
  echo "SKIP_DOCKER=1: файлы смотрите в каталоге, с которым запущен Main"
fi

section "DONE"
echo "REST:  $BASE_URL/sql"
echo "Debug: localhost:${DEBUG_PORT}"
echo "Stop:  docker compose -p ${PROJECT} down -v"
