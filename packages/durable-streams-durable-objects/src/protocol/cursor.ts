/**
 * Interval-based cursor generation for CDN cache collapsing.
 *
 * Cursors are decimal interval numbers since a fixed epoch. Responses must never
 * return a cursor <= what the client sent (prevents A->B->A cache cycles), so a
 * client cursor at or ahead of the current interval gets random jitter added.
 * Ported from the reference `cursor.ts`.
 */

const DEFAULT_CURSOR_EPOCH_MS = Date.parse(`2024-10-09T00:00:00.000Z`);
const DEFAULT_CURSOR_INTERVAL_SECONDS = 20;
const MAX_JITTER_SECONDS = 3600;
const MIN_JITTER_SECONDS = 1;

function calculateCursorInterval(now: number): number {
  const intervalMs = DEFAULT_CURSOR_INTERVAL_SECONDS * 1000;
  return Math.floor((now - DEFAULT_CURSOR_EPOCH_MS) / intervalMs);
}

function generateJitterIntervals(): number {
  const jitterSeconds =
    MIN_JITTER_SECONDS +
    Math.floor(Math.random() * (MAX_JITTER_SECONDS - MIN_JITTER_SECONDS + 1));
  return Math.max(1, Math.ceil(jitterSeconds / DEFAULT_CURSOR_INTERVAL_SECONDS));
}

/**
 * Generate a response cursor, guaranteeing monotonic progression:
 * - no client cursor or client behind current -> current interval
 * - client at/ahead of current -> client + jitter (strictly greater)
 */
export function generateResponseCursor(clientCursor: string | undefined): string {
  const currentInterval = calculateCursorInterval(Date.now());

  if (!clientCursor) {
    return String(currentInterval);
  }

  const clientInterval = parseInt(clientCursor, 10);
  if (isNaN(clientInterval) || clientInterval < currentInterval) {
    return String(currentInterval);
  }

  return String(clientInterval + generateJitterIntervals());
}
