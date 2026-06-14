/**
 * Protocol header names (canonical casing), SSE control fields, query params,
 * and shared response header helpers.
 */

export const STREAM_OFFSET_HEADER = `Stream-Next-Offset`;
export const STREAM_CURSOR_HEADER = `Stream-Cursor`;
export const STREAM_UP_TO_DATE_HEADER = `Stream-Up-To-Date`;
export const STREAM_CLOSED_HEADER = `Stream-Closed`;
export const STREAM_SEQ_HEADER = `Stream-Seq`;
export const STREAM_TTL_HEADER = `Stream-TTL`;
export const STREAM_EXPIRES_AT_HEADER = `Stream-Expires-At`;

export const PRODUCER_ID_HEADER = `Producer-Id`;
export const PRODUCER_EPOCH_HEADER = `Producer-Epoch`;
export const PRODUCER_SEQ_HEADER = `Producer-Seq`;
export const PRODUCER_EXPECTED_SEQ_HEADER = `Producer-Expected-Seq`;
export const PRODUCER_RECEIVED_SEQ_HEADER = `Producer-Received-Seq`;

export const STREAM_SSE_DATA_ENCODING_HEADER = `Stream-SSE-Data-Encoding`;

export const STREAM_FORKED_FROM_HEADER = `Stream-Forked-From`;
export const STREAM_FORK_OFFSET_HEADER = `Stream-Fork-Offset`;
export const STREAM_FORK_SUB_OFFSET_HEADER = `Stream-Fork-Sub-Offset`;

/** SSE control-event JSON field names (camelCase, not header casing). */
export const SSE_OFFSET_FIELD = `streamNextOffset`;
export const SSE_CURSOR_FIELD = `streamCursor`;
export const SSE_CLOSED_FIELD = `streamClosed`;
export const SSE_UP_TO_DATE_FIELD = `upToDate`;

export const OFFSET_QUERY_PARAM = `offset`;
export const LIVE_QUERY_PARAM = `live`;
export const CURSOR_QUERY_PARAM = `cursor`;

/**
 * Build a Headers object preloaded with CORS and browser security headers that
 * must appear on every response (including errors, SSE, and long-poll).
 */
export function baseHeaders(): Headers {
  const h = new Headers();
  h.set(`access-control-allow-origin`, `*`);
  h.set(`access-control-allow-methods`, `GET, POST, PUT, DELETE, HEAD, OPTIONS`);
  h.set(
    `access-control-allow-headers`,
    `content-type, authorization, Stream-Seq, Stream-TTL, Stream-Expires-At, Stream-Closed, Producer-Id, Producer-Epoch, Producer-Seq, Stream-Forked-From, Stream-Fork-Offset, Stream-Fork-Sub-Offset, If-None-Match`,
  );
  h.set(
    `access-control-expose-headers`,
    `Stream-Next-Offset, Stream-Cursor, Stream-Up-To-Date, Stream-Closed, Producer-Epoch, Producer-Seq, Producer-Expected-Seq, Producer-Received-Seq, etag, content-type, content-encoding, vary`,
  );
  h.set(`x-content-type-options`, `nosniff`);
  h.set(`cross-origin-resource-policy`, `cross-origin`);
  return h;
}

/** A text/plain error response carrying the base headers. */
export function textResponse(status: number, body: string, extra?: Headers): Response {
  const headers = extra ?? baseHeaders();
  headers.set(`content-type`, `text/plain`);
  return new Response(body, { status, headers });
}
