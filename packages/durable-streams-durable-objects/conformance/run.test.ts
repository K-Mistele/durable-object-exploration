/**
 * Conformance entrypoint for Vitest.
 *
 * The published `durable-streams-server-conformance` CLI discovers its `vitest`
 * binary via paths that don't match bun's `.bun/` layout and passes its runner
 * as a positional filter (which only runs files matching the default include
 * glob). This file lets Vitest collect the suite directly and lets us pass
 * options (baseUrl, longPollTimeoutMs) via env.
 */
import { runConformanceTests } from "@durable-streams/server-conformance-tests";

const baseUrl = process.env.CONFORMANCE_TEST_URL ?? `http://localhost:8787`;

// The server's long-poll timeout is 20s, so the long-poll describe's per-test
// timeout (longPollTimeoutMs + 1000) needs comfortable headroom above 20s.
// Tests outside that describe (e.g. offset=now) use Vitest's global testTimeout,
// which scripts/conformance.sh raises to match.
const longPollTimeoutMs = Number(process.env.CONFORMANCE_LONG_POLL_TIMEOUT_MS ?? 25000);

runConformanceTests({ baseUrl, longPollTimeoutMs });
