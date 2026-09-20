#!/usr/bin/env bash
# Every chaos script ends here: run the reconciler and the replay check, and fail
# loudly if any invariant is broken (spec §8). Exits non-zero on the first failure.
set -euo pipefail

echo "── [verify] reconciler: checking I1–I8 against Postgres ──────────────────"
if ! uv run python -m services.reconciler --once; then
  echo "!! CHAOS FAILED: reconciler found a broken invariant" >&2
  exit 1
fi

echo "── [verify] replay: rebuilding events from offset 0 and diffing (I9/I10) ─"
if ! uv run python -m scripts.replay --verify; then
  echo "!! CHAOS FAILED: replay does not match the live log" >&2
  exit 1
fi

echo "✓ ALL INVARIANTS HOLD after chaos"
