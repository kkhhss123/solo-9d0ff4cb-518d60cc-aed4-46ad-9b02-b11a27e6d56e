#!/usr/bin/env bash
# Mirror fan-out demo without Docker (uses local Python processes).
#
# Starts TWO sample update stations and the gateway, then shows:
#   1. one upload delivered to BOTH stations (POST /upload/mirror);
#   2. site-b rejecting mid-stream while site-a still receives the
#      COMPLETE image - the receipt lists per-site status + reason;
#   3. both stations rejecting while the client has PAUSED sending -
#      the receipt is still delivered, then the next upload works.
#
# With Docker Compose the same demo is:
#   docker compose up --build
#   python3 -I client/upload_client.py <file> \
#       --gateway http://localhost:8000/upload/mirror
#
# Usage:  bash demo/run_mirror_demo.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PY="${PYTHON:-python3}"
GW_PORT="${GW_PORT:-18001}"
A_PORT="${A_PORT:-18081}"
B_PORT="${B_PORT:-18082}"
LIMIT_A=1048576   # site-a accepts up to 1 MiB
LIMIT_B=16384     # site-b rejects above 16 KiB
WORK="$(mktemp -d)"
PIDS=()
trap 'kill ${PIDS[@]} 2>/dev/null || true; rm -rf "$WORK"' EXIT

start_site() {  # name port limit
    "$PY" -I "$ROOT/upstream/app.py" --host 127.0.0.1 --port "$2" \
        --max-bytes "$3" --store-dir "$WORK/data-$1" --site-name "$1" \
        >"$WORK/$1.log" 2>&1 &
    PIDS+=($!)
}

wait_port() {
    for _ in $(seq 1 50); do
        if "$PY" -c "import socket; socket.create_connection(('127.0.0.1',$1),0.5).close()" 2>/dev/null; then
            return
        fi
        sleep 0.1
    done
    echo "port $1 never came up" >&2; exit 1
}

stats() {  # port
    "$PY" -c "import json,sys,urllib.request; print(json.dumps(json.load(urllib.request.urlopen(f'http://127.0.0.1:{sys.argv[1]}/stats')), indent=2))" "$1"
}

echo "== starting site-a (limit ${LIMIT_A}), site-b (limit ${LIMIT_B}) and the mirror gateway =="
start_site site-a "$A_PORT" "$LIMIT_A"
start_site site-b "$B_PORT" "$LIMIT_B"
"$PY" -I "$ROOT/gateway/app.py" --host 127.0.0.1 --port "$GW_PORT" \
    --upstream-host 127.0.0.1 --upstream-port "$A_PORT" --mode drain \
    --mirror-upstream "site-a=127.0.0.1:$A_PORT" \
    --mirror-upstream "site-b=127.0.0.1:$B_PORT" \
    --mirror-slow-mode buffer --mirror-buffer-chunks 4 \
    >"$WORK/gateway.log" 2>&1 &
PIDS+=($!)
wait_port "$GW_PORT"

dd if=/dev/urandom of="$WORK/ok.bin" bs=1024 count=8 status=none
dd if=/dev/urandom of="$WORK/big.bin" bs=1024 count=128 status=none
MIRROR="http://127.0.0.1:$GW_PORT/upload/mirror"

echo
echo "== [1/3] one upload, both stations receive it (8 KiB) =="
"$PY" -I "$ROOT/client/upload_client.py" "$WORK/ok.bin" --gateway "$MIRROR"

echo
echo "== [2/3] 128 KiB image: site-b rejects at 16 KiB, site-a gets it ALL =="
"$PY" -I "$ROOT/client/upload_client.py" "$WORK/big.bin" --gateway "$MIRROR" || true

echo
echo "-- site-a stats (must show the full 128 KiB + 8 KiB) --"
stats "$A_PORT"
echo "-- site-b stats (must show a rejection far below 128 KiB) --"
stats "$B_PORT"
"$PY" - "$A_PORT" "$B_PORT" <<'EOF'
import json, sys, urllib.request
a = json.load(urllib.request.urlopen(f"http://127.0.0.1:{sys.argv[1]}/stats"))
b = json.load(urllib.request.urlopen(f"http://127.0.0.1:{sys.argv[2]}/stats"))
assert a["total_bytes_received"] == 8192 + 131072, a
assert b["uploads_rejected"] == 1 and b["total_bytes_received"] < 131072, b
print("OK: site-a received the complete image; site-b rejected early.")
EOF

echo
echo "== [3/3] both stations reject while the client has PAUSED sending =="
echo "   (restart site-a with a 16 KiB limit, then pause after 20 KiB)"
kill "${PIDS[0]}" 2>/dev/null || true
sleep 0.3
start_site site-a "$A_PORT" "$LIMIT_B"
wait_port "$A_PORT"
"$PY" - "$A_PORT" "$B_PORT" <<'EOF'
import sys, urllib.request
for port in sys.argv[1:]:
    req = urllib.request.Request(f"http://127.0.0.1:{port}/stats/reset", method="POST")
    urllib.request.urlopen(req).read()
EOF
"$PY" -I "$ROOT/client/upload_client.py" "$WORK/big.bin" --gateway "$MIRROR" \
    --pause-after 20480 --then-upload "$WORK/ok.bin" || true

echo
echo "== gateway log highlights =="
grep -E "mirror:" "$WORK/gateway.log" || true
