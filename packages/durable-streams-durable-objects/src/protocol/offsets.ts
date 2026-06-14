/**
 * Offset format and arithmetic for Durable Streams.
 *
 * An offset is `<read-seq>_<byte-offset>`, each component a 16-digit zero-padded
 * decimal string. The pair is lexicographically sortable and strictly increasing.
 * The read-seq component is currently always 0; the byte component advances by the
 * frame-inclusive size of each appended message (4-byte length prefix + payload +
 * 1-byte newline). A message's stored offset is the offset AFTER it (next read
 * position), matching the Node reference server's `appendToStream`.
 */

export const ZERO_OFFSET = `0000000000000000_0000000000000000`;

/** 4-byte length prefix + 1-byte newline, counted into every offset advance. */
export const FRAME_OVERHEAD = 5;

/** Valid GET `offset` query values: sentinels or `<digits>_<digits>`. */
export const GET_OFFSET_RE = /^(-1|now|\d+_\d+)$/;

/** Valid `Stream-Fork-Offset` header value: `<digits>_<digits>` (no sentinels). */
export const FORK_OFFSET_RE = /^\d+_\d+$/;

function pad16(n: number): string {
  return String(n).padStart(16, `0`);
}

/**
 * Compute the offset after appending `payloadLen` bytes at `currentOffset`.
 * Mirrors the reference: read-seq is preserved, byte-offset += 5 + payloadLen.
 */
export function nextOffset(currentOffset: string, payloadLen: number): string {
  const parts = currentOffset.split(`_`).map(Number);
  const readSeq = parts[0]!;
  const byteOffset = parts[1]!;
  const newByteOffset = byteOffset + FRAME_OVERHEAD + payloadLen;
  return `${pad16(readSeq)}_${pad16(newByteOffset)}`;
}
