#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
SFU_DIR="$ROOT/sfu"
WEB_DIR="$ROOT/web"
SFU_BIN="${TMPDIR:-/tmp}/piccolo-showcase-sfu"
CONTROL_URL="http://127.0.0.1:14545"
WEB_URL="http://127.0.0.1:14546"

SFU_PID=""
WEB_PID=""

cleanup() {
  local code=$?
  if [[ -n "$WEB_PID" ]]; then kill "$WEB_PID" 2>/dev/null || true; fi
  if [[ -n "$SFU_PID" ]]; then kill "$SFU_PID" 2>/dev/null || true; fi
  wait 2>/dev/null || true
  exit "$code"
}
trap cleanup INT TERM EXIT

echo "Building showcase SFU..."
(cd "$SFU_DIR" && go build -o "$SFU_BIN" .)

"$SFU_BIN" &
SFU_PID=$!

for _ in $(seq 1 50); do
  if curl -sf "$CONTROL_URL/status" >/dev/null 2>&1; then break; fi
  sleep 0.1
done
curl -sf "$CONTROL_URL/status" >/dev/null || { echo "SFU failed to start on $CONTROL_URL" >&2; exit 1; }

node "$WEB_DIR/server.ts" --port 14546 --control "$CONTROL_URL" &
WEB_PID=$!

for _ in $(seq 1 50); do
  if curl -sf "$WEB_URL/" >/dev/null 2>&1; then break; fi
  sleep 0.1
done
curl -sf "$WEB_URL/" >/dev/null || { echo "Web Studio failed to start on $WEB_URL" >&2; exit 1; }

echo ""
echo "PiccoloRTC Showcase ready:"
echo "  Web Studio:  $WEB_URL"
echo "  SFU Control: $CONTROL_URL/status"
echo "  Press Ctrl+C to stop both."
echo ""

wait "$SFU_PID" "$WEB_PID"
