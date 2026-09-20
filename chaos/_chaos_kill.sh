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
  echo "[chaos] SIGKILL ${CONTAINER} (round ${i}/${ROUNDS}); restart policy brings it back"
  docker kill "${CONTAINER}" >/dev/null 2>&1 || echo "[chaos] (already down; will restart)"
  sleep "${INTERVAL}"
done

echo "[chaos] letting the pipeline drain before verifying..."
sleep 15
exec "${here}/verify.sh"
