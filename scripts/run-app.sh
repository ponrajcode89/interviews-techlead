#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

cleanup() {
  trap - INT TERM HUP
  pkill -TERM -P $$ 2>/dev/null || true
  wait 2>/dev/null || true
  exit 0
}
trap cleanup INT TERM HUP

echo "[app] Starting Node.js / TypeScript Express server on :8080..."
exec pnpm run dev
