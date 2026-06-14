/**
 * JSON-mode message processing and response flattening.
 *
 * Storage representation of a JSON append is the comma-joined re-serialized JSON
 * values with a trailing comma (e.g. `{"a":1},{"b":2},`). On read, all stored
 * fragments across all messages are flattened into a single JSON array. Ported
 * verbatim from the reference server's `store.ts`.
 */

const encoder = new TextEncoder();
const decoder = new TextDecoder();

export interface JsonMessage {
  data: Uint8Array;
  offset: string;
}

/**
 * Process JSON data for an append.
 * - Validates JSON (throws `Invalid JSON`).
 * - Flattens one array level; stores values comma-joined with a trailing comma.
 * - Empty `[]` returns empty bytes when `isInitialCreate` (PUT), else throws
 *   `Empty arrays are not allowed` (POST).
 */
export function processJsonAppend(data: Uint8Array, isInitialCreate = false): Uint8Array {
  const text = decoder.decode(data);

  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new Error(`Invalid JSON`);
  }

  let result: string;
  if (Array.isArray(parsed)) {
    if (parsed.length === 0) {
      if (isInitialCreate) {
        return new Uint8Array(0);
      }
      throw new Error(`Empty arrays are not allowed`);
    }
    const elements = parsed.map((item) => JSON.stringify(item));
    result = elements.join(`,`) + `,`;
  } else {
    result = JSON.stringify(parsed) + `,`;
  }

  return encoder.encode(result);
}

/** Strip trailing whitespace and one trailing comma from a stored JSON fragment. */
export function decodeStoredJsonMessage(data: Uint8Array): string {
  let text = decoder.decode(data).trimEnd();
  if (text.endsWith(`,`)) {
    text = text.slice(0, -1);
  }
  return text;
}

/**
 * Inject `headers.offset` into state-stream messages (objects whose `headers`
 * carry a string `operation` or `control`). All other values pass through.
 */
function enrichJsonValueWithOffset(parsed: unknown, offset: string): string {
  if (!parsed || typeof parsed !== `object` || Array.isArray(parsed)) {
    return JSON.stringify(parsed);
  }

  const candidate = parsed as { headers?: Record<string, unknown> };
  const headers = candidate.headers;

  if (!headers || typeof headers !== `object`) {
    return JSON.stringify(parsed);
  }

  const isStateChange = typeof headers.operation === `string`;
  const isStateControl = typeof headers.control === `string`;
  if (!isStateChange && !isStateControl) {
    return JSON.stringify(parsed);
  }

  return JSON.stringify({
    ...candidate,
    headers: { ...headers, offset },
  });
}

/** Flatten all stored JSON messages into a single JSON array response body. */
export function formatJsonMessages(messages: Array<JsonMessage>): Uint8Array {
  if (messages.length === 0) {
    return encoder.encode(`[]`);
  }

  const items = messages.flatMap((message) => {
    const rawFragment = decodeStoredJsonMessage(message.data);
    const parsed = JSON.parse(`[${rawFragment}]`) as Array<unknown>;
    return parsed.map((value) => enrichJsonValueWithOffset(value, message.offset));
  });

  return encoder.encode(`[${items.join(`,`)}]`);
}
