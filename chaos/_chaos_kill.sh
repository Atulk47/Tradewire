#!/usr/bin/env bash
# Shared helper: SIGKILL a service container every $INTERVAL seconds for $ROUNDS
# rounds (docker-compose restarts it), then verify every invariant still holds.
#   _chaos_kill.sh <service>
set -uo pipefail

SERVICE=${1:?usage: _chaos_kill.sh <service>}
CONTAINER="tradewire-${SERVICE}"
ROUNDS=${ROUNDS:-3}
INTERVAL=${INTERVAL:-20}
here=$(cd "$(dirname "$0")" && pwd)

echo "[chaos] disrupting '${SERVICE}' — ${ROUNDS} kills, ${INTERVAL}s apart (run ./chaos/load.sh alongside)"
for i in $(seq 1 "$ROUNDS"); do
  echo "[chaos] SIGKILL ${CONTAINER} (round ${i}/${ROUNDS})"
  docker kill "${CONTAINER}" >/dev/null 2>&1 || echo "[chaos] (already down)"
  sleep 2
  # Bring it back explicitly — Docker Desktop does not reliably fire the compose
  # restart policy on `docker kill`, and this exercises the same crash recovery.
  echo "[chaos] restarting ${SERVICE}; it restores its snapshot and replays"
  docker compose up -d "${SERVICE}" >/dev/null 2>&1 || docker start "${CONTAINER}" >/dev/null 2>&1
  sleep "${INTERVAL}"
done

echo "[chaos] letting the pipeline drain before verifying..."
sleep 15
exec "${here}/verify.sh"
