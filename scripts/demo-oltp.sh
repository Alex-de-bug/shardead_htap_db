#!/usr/bin/env bash
set -euo pipefail

# OLTP-демо: DDL, INSERT, SELECT/WHERE/ORDER BY, JOIN, GROUP BY,
# UPDATE, DELETE, rowsAffected и восстановление после restart.
#
# Запуск:
#   ./scripts/demo-oltp.sh
#   SKIP_DOCKER=1 BASE_URL=http://localhost:8080 ./scripts/demo-oltp.sh
#
# Скрипт поднимает отдельный compose project, чтобы не мешать другим данным.

PROJECT="${PROJECT:-htap-oltp-demo}"
DB_PORT="${DB_PORT:-8080}"
DEBUG_PORT="${DEBUG_PORT:-5005}"
SKIP_DOCKER="${SKIP_DOCKER:-0}"
BASE_URL="${BASE_URL:-http://localhost:${DB_PORT}}"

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
    docker compose -p "$PROJECT" up -d --build
fi
wait_db

section "DDL"
sql "CREATE TABLE users (id INT PK SHARDKEY, name STRING)"
sql "CREATE TABLE profiles (id INT PK, city STRING)"
sql "CREATE TABLE orders (id INT PK, user_id INT, amount INT)"

section "DML: INSERT"
sql "INSERT INTO users VALUES (1, 'alice')"
sql "INSERT INTO users VALUES (2, 'bob')"
sql "INSERT INTO users VALUES (3, 'carol')"
sql "INSERT INTO profiles VALUES (1, 'NY')"
sql "INSERT INTO profiles VALUES (2, 'SF')"
sql "INSERT INTO profiles VALUES (3, 'LA')"
sql "INSERT INTO orders VALUES (100, 1, 50)"
sql "INSERT INTO orders VALUES (101, 1, 70)"
sql "INSERT INTO orders VALUES (102, 2, 30)"
sql "INSERT INTO orders VALUES (103, 3, 90)"

section "SELECT / WHERE / ORDER BY"
sql "SELECT * FROM users ORDER BY id ASC"
sql "SELECT * FROM users WHERE id = 2"
sql "SELECT id, name FROM users WHERE id >= 2 ORDER BY id DESC"

section "JOIN"
sql "SELECT * FROM users JOIN profiles ON id ORDER BY id ASC"

section "GROUP BY"
sql "SELECT user_id, COUNT(*), SUM(amount) FROM orders GROUP BY user_id ORDER BY user_id ASC"

section "UPDATE и rowsAffected"
sql "UPDATE users SET name = 'ALICE' WHERE id = 1"
sql "SELECT name FROM users WHERE id = 1"

section "DELETE и rowsAffected"
sql "DELETE FROM orders WHERE id = 102"
sql "SELECT COUNT(*) FROM orders"

if [ "$SKIP_DOCKER" != "1" ]; then
  section "RECOVERY: restart container"
  docker compose -p "$PROJECT" restart db >/dev/null
  wait_db
  echo "После restart данные должны восстановиться из WAL:"
  sql "SELECT COUNT(*) FROM users"
  sql "SELECT COUNT(*) FROM orders"
else
  section "RECOVERY"
  echo "SKIP_DOCKER=1: restart/recovery не выполнялся"
fi

section "DONE"
echo "REST:  $BASE_URL/sql"
echo "Debug: localhost:${DEBUG_PORT}"
echo "Stop:  docker compose -p ${PROJECT} down -v"
