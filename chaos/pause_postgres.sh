#!/usr/bin/env bash
# Freeze Postgres for 10s at a time during load (docker pause), then verify that
# every invariant still holds once it thaws — the API should 503 and consumers
# should retry with backoff, never committing an offset without a durable write.
set -uo pipefail

ROUNDS=${ROUNDS:-2}
here=$(cd "$(dirname "$0")" && pwd)

echo "[chaos] pausing Postgres ${ROUNDS}× for 10s each (run ./chaos/load.sh alongside)"
for i in $(seq 1 "$ROUNDS"); do
  echo "[chaos] pause tradewire-postgres (round ${i}/${ROUNDS})"
  docker pause tradewire-postgres >/dev/null
  sleep 10
  docker unpause tradewire-postgres >/dev/null
  echo "[chaos] unpaused; letting services reconnect"
  sleep 10
done

exec "${here}/verify.sh"
