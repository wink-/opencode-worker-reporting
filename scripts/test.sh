#!/usr/bin/env bash
# Automated tests for the plugin (Bun).
set -euo pipefail
cd "$(dirname "$0")/.."
command -v bun >/dev/null 2>&1 || { echo "FAIL: bun is not on PATH" >&2; exit 1; }
bun test
