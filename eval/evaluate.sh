#!/usr/bin/env bash
# Functional evaluation entry point. Exit 0 only when every objective check passes.
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1
fail=0
if [[ -f scripts/test.sh ]]; then
  if ! bash scripts/test.sh; then echo "FAIL: scripts/test.sh" >&2; fail=1; fi
else
  echo "FAIL: scripts/test.sh is missing" >&2; fail=1
fi
if [[ -f scripts/isolated-load.sh ]]; then
  if ! bash scripts/isolated-load.sh; then echo "FAIL: scripts/isolated-load.sh" >&2; fail=1; fi
else
  echo "FAIL: scripts/isolated-load.sh is missing" >&2; fail=1
fi
if [[ -x "$HOME/lab/bin/lab" ]]; then
  if ! "$HOME/lab/bin/lab" validate docs; then echo "FAIL: OKF docs validation" >&2; fail=1; fi
fi
if [[ "$fail" -eq 0 ]]; then echo "PASS: objective evaluation"; else echo "FAIL: objective evaluation" >&2; fi
exit "$fail"
