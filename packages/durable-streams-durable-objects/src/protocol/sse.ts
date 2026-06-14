/**
 * Server-Sent Events payload framing.
 */

/**
 * Encode an SSE data payload, splitting on any line terminator so each line gets
 * its own `data:` prefix (per the SSE spec) and CR/LF cannot inject fake events.
 * There is no space after `data:` because clients strip exactly one leading
 * space; adding one would corrupt payloads that begin with a space. Terminated
 * by a blank line. Mirrors the reference `encodeSSEData`.
 */
export function encodeSSEData(payload: string): string {
  const lines = payload.split(/\r\n|\r|\n/);
  return lines.map((line) => `data:${line}`).join(`\n`) + `\n\n`;
}
