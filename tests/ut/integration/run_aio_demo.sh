#!/usr/bin/env bash
set -euo pipefail
# Use a fresh O_DIRECT image for the production SPDK data path.
dir="$(mktemp -d "$3/aio-demo.XXXXXX")"
server_bin="$1"
server=""
cleanup() {
  status=$?
  if ((status != 0)); then cat "$dir"/*.log >&2 2>/dev/null || true; fi
  if [[ -n "$server" ]]; then
    kill -TERM "$server" 2>/dev/null || true
    wait "$server" 2>/dev/null || true
  fi
  rm -rf "$dir"
}
trap cleanup EXIT
start_server() {
  local budget="$1"
  server_log="$dir/$2.log"
  shift 2
  # Open a fresh log in the parent before polling. The previous process used its own file and port.
  : >"$server_log"
  KYTE_CHUNK_META_CHECKPOINT_INTERVAL_US=10000 "$server_bin" 0 --disk-data-dir="$dir" --disk-meta-dir="$dir/meta" \
    --node-config-dir="$dir/node" "$@" >>"$server_log" 2>&1 &
  server=$!
  port=""
  local deadline=$((SECONDS + budget))
  while ((SECONDS < deadline)); do
    port="$(sed -n 's/^.*listening 127\.0\.0\.1:\([0-9]*\).*/\1/p' "$server_log")"
    if [[ -n "$port" ]]; then return 0; fi
    kill -0 "$server" 2>/dev/null || return 1
    sleep 0.05
  done
  echo "server startup timeout reading $server_log" >&2
  return 1
}
# Smoke and restart verification create three default-size 64 MiB Chunks in total.
truncate -s 256M "$dir/device.img"
# First boot includes SPDK format. Reopening below has a separate readiness budget.
start_server 60 format --format-spdk
# The real process exposes a separate, owner-local management listener.
admin_port="$(sed -n 's/^.*admin 127\.0\.0\.1:\([0-9]*\).*/\1/p' "$server_log")"
[[ -n "$admin_port" && "$admin_port" != "$port" ]] || exit 1
exec 3<>"/dev/tcp/127.0.0.1/$admin_port"
admin_body='max_control_qps=300000&sample_window_us=20000'
printf 'PUT /config HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/x-www-form-urlencoded\r\nContent-Length: %s\r\n\r\n%s' "${#admin_body}" "$admin_body" >&3
IFS= read -r -t 3 admin_reply <&3
[[ "$admin_reply" == $'HTTP/1.1 200 OK\r' ]] || exit 1
exec 3>&-
exec 3<>"/dev/tcp/127.0.0.1/$admin_port"
printf 'GET /config HTTP/1.1\r\nHost: localhost\r\n\r\n' >&3
while IFS= read -r -t 3 admin_reply <&3; do
  [[ "$admin_reply" == $'\r' ]] && break
done
IFS= read -r -t 3 admin_reply <&3
[[ "$admin_reply" == 'OK max_control_qps=300000 sample_window_us=20000 '* ]] || exit 1
exec 3>&-
timeout 20s "$2" smoke "$port"
# Confirm the real periodic worker published a snapshot, not only a unit-test API.
for ((attempt=0; attempt<200; ++attempt)); do
  [[ -z "$(find "$dir/meta" -name "chunk_meta_checkpoint.*" ! -name "*.tmp" -print -quit)" ]] || break
  sleep 0.01
done
test -n "$(find "$dir/meta" -name "chunk_meta_checkpoint.*" ! -name "*.tmp" -print -quit)"
# SIGKILL tests validated observed-length recovery, not durable ACK semantics.
kill -KILL "$server"
wait "$server" 2>/dev/null || true
server=""
start_server 10 reopen
timeout 20s "$2" verify "$port"
kill -TERM "$server"
wait "$server"
server=""
echo 'PASS AIO image: independent demo client, checkpoint, crash recovery and graceful shutdown'
