#!/usr/bin/env bash
# Background trading load: place random crossing limit orders through the API so the
# kill/pause chaos scripts have traffic to disrupt. Runs until killed (Ctrl-C).
#   ./chaos/load.sh [API_URL]
set -uo pipefail

API=${1:-http://localhost:8000}
KEYS=(demo-alice demo-bob demo-carol)
SYMBOLS=(INFY TCS HDFCBANK RELIANCE ICICIBANK SBIN)

echo "[load] placing orders against $API (Ctrl-C to stop)"
while true; do
  key=${KEYS[$RANDOM % ${#KEYS[@]}]}
  sym=${SYMBOLS[$RANDOM % ${#SYMBOLS[@]}]}
  side=$([ $((RANDOM % 2)) -eq 0 ] && echo BUY || echo SELL)
  price=$(( (RANDOM % 40 + 980) * 25 ))   # 24,500..25,475 paise, multiple of 25
  qty=$(( RANDOM % 5 + 1 ))
  curl -s -o /dev/null -X POST "$API/v1/orders" \
    -H "Authorization: Bearer $key" \
    -H "Idempotency-Key: load-$RANDOM-$RANDOM" \
    -H "Content-Type: application/json" \
    -d "{\"symbol\":\"$sym\",\"side\":\"$side\",\"type\":\"LIMIT\",\"tif\":\"GTC\",\"qty\":$qty,\"price\":$price}" \
    || true
  sleep 0.1
done
