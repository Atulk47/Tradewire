#!/usr/bin/env bash
# Kill the settlement container repeatedly during load, then verify invariants (spec §8).
exec "$(cd "$(dirname "$0")" && pwd)/_chaos_kill.sh" settlement
