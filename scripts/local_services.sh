#!/usr/bin/env bash
# Throwaway Postgres and Redis for tests and proofs, on machines without Docker.
# Postgres keeps its default durability (fsync and synchronous_commit on).
set -euo pipefail
DIR="${RELAY_LOCAL_DIR:-/tmp/webhook-relay-services}"
PG_PORT=55432 REDIS_PORT=56379
BIN="$(dirname "$(ls /usr/lib/postgresql/*/bin/pg_ctl 2>/dev/null | tail -1 || command -v pg_ctl)")"
as_pg() { if [ "$(id -u)" = 0 ]; then runuser -u postgres -- "$@"; else "$@"; fi; }

case "${1:-}" in
start)
  mkdir -p "$DIR"; if [ "$(id -u)" = 0 ]; then chown postgres "$DIR"; fi
  cd "$DIR"
  if [ ! -d "$DIR/pg" ]; then
    as_pg "$BIN/initdb" -D "$DIR/pg" -U postgres --auth=trust -E UTF8 >/dev/null
  fi
  as_pg "$BIN/pg_ctl" -D "$DIR/pg" -l "$DIR/pg.log" -w \
    -o "-p $PG_PORT -k $DIR -c listen_addresses=127.0.0.1 -c shared_buffers=512MB -c max_wal_size=4GB" \
    start >/dev/null
  redis-server --port $REDIS_PORT --bind 127.0.0.1 --save '' --appendonly no \
    --daemonize yes --dir "$DIR" --pidfile "$DIR/redis.pid" >/dev/null
  echo "postgres :$PG_PORT and redis :$REDIS_PORT are up"
  ;;
stop)
  as_pg "$BIN/pg_ctl" -D "$DIR/pg" -m fast -w stop || true
  redis-cli -p $REDIS_PORT shutdown nosave || true
  ;;
*) echo "usage: $0 start|stop" >&2; exit 2 ;;
esac
