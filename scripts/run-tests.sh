#!/usr/bin/env bash
set -uo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

while true; do
  echo "[tests] Running pnpm run typecheck && pnpm test..."
  (pnpm run typecheck && pnpm test) || true
  echo ""
  echo "[tests] Finished. Press Enter in this pane (or 'r' in mprocs) to re-run."
  IFS= read -r _ || break
done
