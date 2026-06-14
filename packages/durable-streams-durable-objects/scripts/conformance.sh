#!/usr/bin/env bash
#
# Run the Durable Streams server conformance suite against a running server.
#
# The published `durable-streams-server-conformance` CLI locates its `vitest`
# binary via paths that don't match bun's `.bun/` install layout (and passes its
# runner as a positional filter, which only runs files matching the default
# include glob). This script instead invokes the vitest bundled with the
# conformance package directly against our own conformance/run.test.ts entry.
#
# Usage:
#   CONFORMANCE_TEST_URL=http://localhost:8787 bash scripts/conformance.sh [vitest args]
#
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"   # package directory
ROOT="$(cd "$HERE/../.." && pwd)"                          # workspace root

VITEST_BIN="$(find "$ROOT/node_modules/.bun" -path '*server-conformance-tests*/node_modules/.bin/vitest' 2>/dev/null | head -1 || true)"
if [ -z "${VITEST_BIN:-}" ]; then
  VITEST_BIN="$(command -v vitest || true)"
fi
if [ -z "${VITEST_BIN:-}" ]; then
  echo "error: could not find a vitest binary for the conformance suite" >&2
  exit 1
fi

export CONFORMANCE_TEST_URL="${CONFORMANCE_TEST_URL:-http://localhost:8787}"
echo "Running conformance suite against ${CONFORMANCE_TEST_URL}"
cd "$HERE"
# Global Vitest test timeout headroom for tests that wait on the server's 20s
# long-poll/SSE timeout but don't use the conformance long-poll per-test timeout.
exec "$VITEST_BIN" run conformance/run.test.ts --no-coverage --reporter=default --testTimeout=30000 "$@"
