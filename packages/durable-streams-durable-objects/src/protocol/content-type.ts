/**
 * Content-type normalization and mode detection.
 */

/**
 * Normalize a content-type to its lowercase media type, dropping parameters
 * such as `; charset=utf-8`. Matches the reference `normalizeContentType`.
 */
export function normalizeContentType(contentType: string | undefined | null): string {
  if (!contentType) return ``;
  return contentType.split(`;`)[0]!.trim().toLowerCase();
}

/** A stream is in JSON mode when its content-type normalizes to application/json. */
export function isJsonMode(contentType: string | undefined | null): boolean {
  return normalizeContentType(contentType) === `application/json`;
}

/**
 * Whether SSE data events for this content-type must be base64 encoded.
 * Text and JSON are sent natively; everything else (binary) is base64.
 */
export function sseUsesBase64(contentType: string | undefined | null): boolean {
  const ct = normalizeContentType(contentType);
  const isTextCompatible = ct.startsWith(`text/`) || ct === `application/json`;
  return !isTextCompatible;
}
