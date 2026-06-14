/**
 * Durable Streams protocol server: one SQLite-backed Durable Object per stream.
 *
 * The Worker routes `/v1/stream/{path}` to `env.STREAMS.getByName(pathname)`, so
 * the DO instance is uniquely keyed by the stream's URL path. Each DO owns all
 * mutable state for its one stream. The runtime serializes requests to a DO and
 * SQL writes coalesce between awaits, so the append/validation path is atomic
 * without explicit locks (unlike the Node reference, which needs per-producer
 * locks). Live readers (long-poll, SSE) are held open in memory while the
 * request pins the DO.
 */

import { DurableObject } from "cloudflare:workers";

import { StreamStore, toU8, type Meta, type StoredMessage } from "./store";
import { ZERO_OFFSET, nextOffset, GET_OFFSET_RE, FORK_OFFSET_RE } from "./protocol/offsets";
import { normalizeContentType, isJsonMode, sseUsesBase64 } from "./protocol/content-type";
import { processJsonAppend, formatJsonMessages } from "./protocol/json";
import {
  validateProducer,
  type ProducerState,
  type ProducerValidationResult,
} from "./protocol/producer";
import { generateResponseCursor } from "./protocol/cursor";
import { encodeSSEData } from "./protocol/sse";
import {
  baseHeaders,
  textResponse,
  STREAM_OFFSET_HEADER,
  STREAM_CURSOR_HEADER,
  STREAM_UP_TO_DATE_HEADER,
  STREAM_CLOSED_HEADER,
  STREAM_SEQ_HEADER,
  STREAM_TTL_HEADER,
  STREAM_EXPIRES_AT_HEADER,
  PRODUCER_ID_HEADER,
  PRODUCER_EPOCH_HEADER,
  PRODUCER_SEQ_HEADER,
  PRODUCER_EXPECTED_SEQ_HEADER,
  PRODUCER_RECEIVED_SEQ_HEADER,
  STREAM_SSE_DATA_ENCODING_HEADER,
  STREAM_FORKED_FROM_HEADER,
  STREAM_FORK_OFFSET_HEADER,
  STREAM_FORK_SUB_OFFSET_HEADER,
  SSE_OFFSET_FIELD,
  SSE_CURSOR_FIELD,
  SSE_CLOSED_FIELD,
  SSE_UP_TO_DATE_FIELD,
  OFFSET_QUERY_PARAM,
  LIVE_QUERY_PARAM,
  CURSOR_QUERY_PARAM,
} from "./protocol/headers";

const STREAM_PREFIX = `/v1/stream/`;

/**
 * Server-side long-poll / SSE keep-alive timeout before emitting a 204 (or SSE
 * keep-alive control event). 20s is a production-appropriate value that reduces
 * idle reconnect churn. The conformance runner raises Vitest's test timeout
 * above this (see scripts/conformance.sh and conformance/run.test.ts) so the
 * long-poll / offset=now timeout tests have headroom.
 */
const LONG_POLL_TIMEOUT_MS = 20_000;

/**
 * Maximum bytes stored per message row. Durable Object SQLite rejects oversized
 * values (`SQLITE_TOOBIG`), so a single large byte-mode append is transparently
 * split across rows; reads concatenate them back. Stays well under the limit.
 */
const MAX_CHUNK_BYTES = 1_000_000;

interface AppendOptions {
  seq?: string;
  contentType?: string;
  producerId?: string;
  producerEpoch?: number;
  producerSeq?: number;
  close?: boolean;
}

interface AppendResult {
  message: { offset: string } | null;
  producerResult?: ProducerValidationResult;
  streamClosed?: boolean;
}

interface WaitResult {
  messages: StoredMessage[];
  timedOut: boolean;
  streamClosed?: boolean;
}

type ExportForkResult =
  | {
      ok: true;
      contentType: string | null;
      ttlSeconds: number | null;
      expiresAt: string | null;
      forkOffset: string;
      messages: Array<{ offset: string; data: Uint8Array }>;
      subOffsetPrefix: { data: Uint8Array } | null;
    }
  | {
      ok: false;
      error: `not_found` | `soft_deleted` | `content_type_mismatch` | `invalid_offset` | `invalid_sub_offset`;
    };

interface Waiter {
  offset: string;
  deliver: (msgs: StoredMessage[]) => void;
  timeout: ReturnType<typeof setTimeout>;
}

const encoder = new TextEncoder();
const decoder = new TextDecoder();

/** base64 of the UTF-8 bytes of a string (matches Node's Buffer.from(s).toString("base64")). */
function b64utf8(s: string): string {
  const bytes = encoder.encode(s);
  let bin = ``;
  for (const b of bytes) bin += String.fromCharCode(b);
  return btoa(bin);
}

function base64Bytes(data: Uint8Array): string {
  let bin = ``;
  for (const b of data) bin += String.fromCharCode(b);
  return btoa(bin);
}

/** A standalone ArrayBuffer view of the bytes, accepted as a Response body. */
function toBody(data: Uint8Array): ArrayBuffer {
  return data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength) as ArrayBuffer;
}

const STRICT_INTEGER_REGEX = /^\d+$/;
const TTL_REGEX = /^(0|[1-9]\d*)$/;
const SUB_OFFSET_REGEX = /^(0|[1-9]\d*)$/;

export class DurableStreamObject extends DurableObject<Env> {
  private readonly store: StreamStore;
  private readonly waiters = new Set<Waiter>();

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    this.store = new StreamStore(ctx.storage.sql);
    ctx.blockConcurrencyWhile(async () => {
      this.store.initSchema();
    });
  }

  // ==========================================================================
  // Request routing
  // ==========================================================================

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    const path = url.pathname;
    const method = request.method.toUpperCase();

    if (method === `OPTIONS`) {
      return new Response(null, { status: 204, headers: baseHeaders() });
    }

    try {
      switch (method) {
        case `PUT`:
          return await this.handleCreate(path, url, request);
        case `POST`:
          return await this.handleAppend(path, request);
        case `GET`:
          return await this.handleRead(path, url, request);
        case `HEAD`:
          return this.handleHead(path);
        case `DELETE`:
          return await this.handleDelete(path);
        default:
          return textResponse(405, `Method not allowed`);
      }
    } catch (err) {
      return this.mapError(err);
    }
  }

  private mapError(err: unknown): Response {
    if (err instanceof Error) {
      const m = err.message;
      if (m.includes(`Invalid fork sub-offset`)) return textResponse(400, `Invalid fork sub-offset`);
      if (m.includes(`Invalid fork offset`)) {
        return textResponse(400, `Fork offset beyond source stream length`);
      }
      if (m.includes(`active forks`)) {
        return textResponse(
          409,
          `stream was deleted but still has active forks — path cannot be reused until all forks are removed`,
        );
      }
      if (m.includes(`soft-deleted`)) return textResponse(410, `Stream is gone`);
      if (m.includes(`not found`)) return textResponse(404, `Stream not found`);
      if (m.includes(`already exists with different configuration`)) {
        return textResponse(409, `Stream already exists with different configuration`);
      }
      if (m.includes(`Sequence conflict`)) return textResponse(409, `Sequence conflict`);
      if (m.includes(`Content-type mismatch`)) return textResponse(409, `Content-type mismatch`);
      if (m.includes(`Invalid JSON`)) return textResponse(400, `Invalid JSON`);
      if (m.includes(`Empty arrays are not allowed`)) {
        return textResponse(400, `Empty arrays are not allowed`);
      }
    }
    console.error(`[durable-stream] internal error`, err);
    return textResponse(500, `Internal server error`);
  }

  // ==========================================================================
  // Expiry / meta access
  // ==========================================================================

  private isExpired(meta: Meta): boolean {
    const now = Date.now();
    if (meta.expiresAt) {
      const t = new Date(meta.expiresAt).getTime();
      if (!Number.isFinite(t) || now >= t) return true;
    }
    if (meta.ttlSeconds !== null) {
      if (now >= meta.lastAccessedAt + meta.ttlSeconds * 1000) return true;
    }
    return false;
  }

  /**
   * Read meta applying lazy expiry: an expired stream with references is
   * soft-deleted (kept for fork internals); without references it is removed.
   * Returns soft-deleted streams (callers must check `softDeleted`).
   */
  private getMeta(): Meta | undefined {
    const meta = this.store.readMeta();
    if (!meta) return undefined;
    if (this.isExpired(meta)) {
      if (meta.refCount > 0) {
        if (!meta.softDeleted) this.store.setSoftDeleted();
        return { ...meta, softDeleted: true };
      }
      this.deleteStreamData();
      return undefined;
    }
    return meta;
  }

  private deleteStreamData(): void {
    this.store.deleteStream();
    this.cancelWaiters();
  }

  // ==========================================================================
  // PUT - create (and fork)
  // ==========================================================================

  private async handleCreate(path: string, url: URL, request: Request): Promise<Response> {
    let contentType = request.headers.get(`content-type`) ?? undefined;

    const forkedFrom = request.headers.get(STREAM_FORKED_FROM_HEADER) ?? undefined;
    const forkOffsetHeader = request.headers.get(STREAM_FORK_OFFSET_HEADER) ?? undefined;
    const forkSubOffsetRaw = request.headers.get(STREAM_FORK_SUB_OFFSET_HEADER);
    const forkSubOffsetPresent = forkSubOffsetRaw !== null;

    // Sanitize content-type. For forks an omitted/invalid type means "inherit".
    if (!contentType || contentType.trim() === `` || !/^[\w-]+\/[\w-]+/.test(contentType)) {
      contentType = forkedFrom ? undefined : `application/octet-stream`;
    }

    const ttlHeader = request.headers.get(STREAM_TTL_HEADER) ?? undefined;
    const expiresAtHeader = request.headers.get(STREAM_EXPIRES_AT_HEADER) ?? undefined;
    const createClosed = request.headers.get(STREAM_CLOSED_HEADER) === `true`;

    if (ttlHeader && expiresAtHeader) {
      return textResponse(400, `Cannot specify both Stream-TTL and Stream-Expires-At`);
    }

    let ttlSeconds: number | undefined;
    if (ttlHeader) {
      if (!TTL_REGEX.test(ttlHeader)) return textResponse(400, `Invalid Stream-TTL value`);
      ttlSeconds = parseInt(ttlHeader, 10);
      if (isNaN(ttlSeconds) || ttlSeconds < 0) return textResponse(400, `Invalid Stream-TTL value`);
    }

    if (expiresAtHeader) {
      const t = new Date(expiresAtHeader);
      if (isNaN(t.getTime())) return textResponse(400, `Invalid Stream-Expires-At timestamp`);
    }

    if (forkOffsetHeader && !FORK_OFFSET_RE.test(forkOffsetHeader)) {
      return textResponse(400, `Invalid Stream-Fork-Offset format`);
    }

    let forkSubOffset: number | undefined;
    if (forkSubOffsetPresent) {
      if (!forkedFrom) {
        return textResponse(400, `Stream-Fork-Sub-Offset requires Stream-Forked-From`);
      }
      if (forkSubOffsetRaw === null || !SUB_OFFSET_REGEX.test(forkSubOffsetRaw)) {
        return textResponse(400, `Invalid Stream-Fork-Sub-Offset format`);
      }
      forkSubOffset = parseInt(forkSubOffsetRaw, 10);
    }

    const body = new Uint8Array(await request.arrayBuffer());

    const existingRaw = this.store.readMeta();
    const hasUsable =
      existingRaw !== undefined && !this.isExpired(existingRaw) && !existingRaw.softDeleted;
    const isNew = !hasUsable;

    let finalMeta: Meta;
    if (forkedFrom) {
      finalMeta = await this.createFork(path, {
        contentType,
        ttlSeconds,
        expiresAt: expiresAtHeader,
        initialData: body.length > 0 ? body : undefined,
        closed: createClosed,
        forkedFrom,
        forkOffset: forkOffsetHeader,
        forkSubOffset,
      });
    } else {
      finalMeta = this.createLocal(path, {
        contentType,
        ttlSeconds,
        expiresAt: expiresAtHeader,
        initialData: body.length > 0 ? body : undefined,
        closed: createClosed,
      });
    }

    if (finalMeta.ttlSeconds !== null || finalMeta.expiresAt) {
      await this.scheduleExpiryAlarm(finalMeta);
    }

    const headers = baseHeaders();
    headers.set(`content-type`, finalMeta.contentType ?? `application/octet-stream`);
    headers.set(STREAM_OFFSET_HEADER, finalMeta.currentOffset);
    if (isNew) headers.set(`location`, `${url.origin}${path}`);
    if (finalMeta.closed) headers.set(STREAM_CLOSED_HEADER, `true`);

    return new Response(null, { status: isNew ? 201 : 200, headers });
  }

  private createLocal(
    path: string,
    opts: {
      contentType?: string;
      ttlSeconds?: number;
      expiresAt?: string;
      initialData?: Uint8Array;
      closed: boolean;
    },
  ): Meta {
    const existing = this.store.readMeta();
    if (existing) {
      if (this.isExpired(existing)) {
        this.deleteStreamData();
      } else if (existing.softDeleted) {
        throw new Error(`Stream has active forks — path cannot be reused: ${path}`);
      } else {
        // Idempotent create: config must match exactly.
        const ctMatch =
          (normalizeContentType(opts.contentType) || `application/octet-stream`) ===
          (normalizeContentType(existing.contentType) || `application/octet-stream`);
        const ttlMatch = (opts.ttlSeconds ?? null) === existing.ttlSeconds;
        const expMatch = (opts.expiresAt ?? null) === existing.expiresAt;
        const closedMatch = opts.closed === existing.closed;
        if (ctMatch && ttlMatch && expMatch && closedMatch) {
          return existing;
        }
        throw new Error(`Stream already exists with different configuration: ${path}`);
      }
    }

    const now = Date.now();
    const meta: Meta = {
      path,
      contentType: opts.contentType ?? null,
      currentOffset: ZERO_OFFSET,
      closed: opts.closed,
      closedProducerId: null,
      closedEpoch: null,
      closedSeq: null,
      lastSeq: null,
      ttlSeconds: opts.ttlSeconds ?? null,
      expiresAt: opts.expiresAt ?? null,
      createdAt: now,
      lastAccessedAt: now,
      softDeleted: false,
      refCount: 0,
      forkedFrom: null,
      forkOffset: null,
      forkSubOffset: null,
    };
    this.store.putMeta(meta);

    if (opts.initialData && opts.initialData.length > 0) {
      this.appendToStream(meta, opts.initialData, true);
    }

    return meta;
  }

  // ==========================================================================
  // POST - append / close
  // ==========================================================================

  private async handleAppend(path: string, request: Request): Promise<Response> {
    const contentType = request.headers.get(`content-type`) ?? undefined;
    const seq = request.headers.get(STREAM_SEQ_HEADER) ?? undefined;
    const closeStream = request.headers.get(STREAM_CLOSED_HEADER) === `true`;

    const producerId = request.headers.get(PRODUCER_ID_HEADER) ?? undefined;
    const producerEpochStr = request.headers.get(PRODUCER_EPOCH_HEADER) ?? undefined;
    const producerSeqStr = request.headers.get(PRODUCER_SEQ_HEADER) ?? undefined;

    const hasAny =
      producerId !== undefined || producerEpochStr !== undefined || producerSeqStr !== undefined;
    const hasAll =
      producerId !== undefined && producerEpochStr !== undefined && producerSeqStr !== undefined;

    if (hasAny && !hasAll) {
      return textResponse(
        400,
        `All producer headers (Producer-Id, Producer-Epoch, Producer-Seq) must be provided together`,
      );
    }
    if (hasAll && producerId === ``) {
      return textResponse(400, `Invalid Producer-Id: must not be empty`);
    }

    let producerEpoch: number | undefined;
    let producerSeq: number | undefined;
    if (hasAll) {
      if (!STRICT_INTEGER_REGEX.test(producerEpochStr!)) {
        return textResponse(400, `Invalid Producer-Epoch: must be a non-negative integer`);
      }
      producerEpoch = Number(producerEpochStr);
      if (!Number.isSafeInteger(producerEpoch)) {
        return textResponse(400, `Invalid Producer-Epoch: must be a non-negative integer`);
      }
      if (!STRICT_INTEGER_REGEX.test(producerSeqStr!)) {
        return textResponse(400, `Invalid Producer-Seq: must be a non-negative integer`);
      }
      producerSeq = Number(producerSeqStr);
      if (!Number.isSafeInteger(producerSeq)) {
        return textResponse(400, `Invalid Producer-Seq: must be a non-negative integer`);
      }
    }

    const body = new Uint8Array(await request.arrayBuffer());

    // Close-only request (empty body + Stream-Closed: true). Content-Type ignored.
    if (body.length === 0 && closeStream) {
      if (hasAll) {
        return this.closeWithProducer(producerId!, producerEpoch!, producerSeq!);
      }
      return this.closeOnly();
    }

    if (body.length === 0) return textResponse(400, `Empty body`);
    if (!contentType) return textResponse(400, `Content-Type header is required`);

    const meta = this.getMeta();
    if (!meta) return textResponse(404, `Stream not found`);
    if (meta.softDeleted) return textResponse(410, `Stream is gone`);

    let result: AppendResult;
    try {
      result = this.doAppend(meta, body, {
        seq,
        contentType,
        producerId,
        producerEpoch,
        producerSeq,
        close: closeStream,
      });
    } catch (err) {
      return this.mapError(err);
    }
    this.store.touchAccess(Date.now());

    const { message, producerResult, streamClosed } = result;

    // Append to a closed stream.
    if (streamClosed && !message) {
      if (producerResult?.status === `duplicate`) {
        const headers = baseHeaders();
        headers.set(STREAM_OFFSET_HEADER, meta.currentOffset);
        headers.set(STREAM_CLOSED_HEADER, `true`);
        headers.set(PRODUCER_EPOCH_HEADER, String(producerEpoch));
        headers.set(PRODUCER_SEQ_HEADER, String(producerResult.lastSeq));
        return new Response(null, { status: 204, headers });
      }
      const headers = baseHeaders();
      headers.set(`content-type`, `text/plain`);
      headers.set(STREAM_CLOSED_HEADER, `true`);
      headers.set(STREAM_OFFSET_HEADER, meta.currentOffset);
      return new Response(`Stream is closed`, { status: 409, headers });
    }

    if (!producerResult || producerResult.status === `accepted`) {
      const headers = baseHeaders();
      headers.set(STREAM_OFFSET_HEADER, message!.offset);
      if (producerEpoch !== undefined) headers.set(PRODUCER_EPOCH_HEADER, String(producerEpoch));
      if (producerSeq !== undefined) headers.set(PRODUCER_SEQ_HEADER, String(producerSeq));
      if (streamClosed) headers.set(STREAM_CLOSED_HEADER, `true`);
      const status = producerId !== undefined ? 200 : 204;
      return new Response(null, { status, headers });
    }

    switch (producerResult.status) {
      case `duplicate`: {
        const headers = baseHeaders();
        headers.set(PRODUCER_EPOCH_HEADER, String(producerEpoch));
        headers.set(PRODUCER_SEQ_HEADER, String(producerResult.lastSeq));
        if (streamClosed) headers.set(STREAM_CLOSED_HEADER, `true`);
        return new Response(null, { status: 204, headers });
      }
      case `stale_epoch`: {
        const headers = baseHeaders();
        headers.set(`content-type`, `text/plain`);
        headers.set(PRODUCER_EPOCH_HEADER, String(producerResult.currentEpoch));
        return new Response(`Stale producer epoch`, { status: 403, headers });
      }
      case `invalid_epoch_seq`:
        return textResponse(400, `New epoch must start with sequence 0`);
      case `sequence_gap`: {
        const headers = baseHeaders();
        headers.set(`content-type`, `text/plain`);
        headers.set(PRODUCER_EXPECTED_SEQ_HEADER, String(producerResult.expectedSeq));
        headers.set(PRODUCER_RECEIVED_SEQ_HEADER, String(producerResult.receivedSeq));
        return new Response(`Producer sequence gap`, { status: 409, headers });
      }
      default:
        return textResponse(500, `Internal server error`);
    }
  }

  /** Synchronous append orchestration (mirrors the reference store.append order). */
  private doAppend(meta: Meta, data: Uint8Array, options: AppendOptions): AppendResult {
    // Closed check FIRST.
    if (meta.closed) {
      if (
        options.producerId &&
        meta.closedProducerId === options.producerId &&
        meta.closedEpoch === options.producerEpoch &&
        meta.closedSeq === options.producerSeq
      ) {
        return {
          message: null,
          streamClosed: true,
          producerResult: { status: `duplicate`, lastSeq: options.producerSeq! },
        };
      }
      return { message: null, streamClosed: true };
    }

    // Content-type match.
    if (options.contentType && meta.contentType) {
      if (normalizeContentType(options.contentType) !== normalizeContentType(meta.contentType)) {
        throw new Error(
          `Content-type mismatch: expected ${meta.contentType}, got ${options.contentType}`,
        );
      }
    }

    // Producer validation BEFORE Stream-Seq (so retries dedupe to 204).
    let producerResult: ProducerValidationResult | undefined;
    if (
      options.producerId !== undefined &&
      options.producerEpoch !== undefined &&
      options.producerSeq !== undefined
    ) {
      const state = this.store.getProducer(options.producerId);
      producerResult = validateProducer(
        state,
        options.producerId,
        options.producerEpoch,
        options.producerSeq,
        Date.now(),
      );
      if (producerResult.status !== `accepted`) {
        return { message: null, producerResult };
      }
    }

    // Stream-Seq writer coordination.
    if (options.seq !== undefined) {
      if (meta.lastSeq !== null && options.seq <= meta.lastSeq) {
        throw new Error(`Sequence conflict: ${options.seq} <= ${meta.lastSeq}`);
      }
    }

    // appendToStream may throw on invalid JSON BEFORE any mutation.
    const message = this.appendToStream(meta, data)!;

    // State mutation only after a successful append.
    if (producerResult && producerResult.status === `accepted`) {
      this.store.putProducer(producerResult.producerId, producerResult.proposedState);
    }
    if (options.seq !== undefined) {
      this.store.setLastSeq(options.seq);
      meta.lastSeq = options.seq;
    }
    if (options.close) {
      const closedBy =
        options.producerId !== undefined
          ? {
              producerId: options.producerId,
              epoch: options.producerEpoch!,
              seq: options.producerSeq!,
            }
          : null;
      this.store.setClosed(closedBy);
      meta.closed = true;
    }

    // Deliver to live readers: new data first, then the close signal.
    this.notifyAppend();
    if (options.close) this.notifyClosed();

    if (producerResult || options.close) {
      return { message, producerResult, streamClosed: options.close };
    }
    return { message };
  }

  /**
   * Append processed data as one message, advancing the offset frame-inclusively.
   * Returns null only for an empty-array JSON initial create. Mutates `meta`.
   */
  private appendToStream(
    meta: Meta,
    data: Uint8Array,
    isInitialCreate = false,
  ): { offset: string; data: Uint8Array } | null {
    const now = Date.now();

    if (isJsonMode(meta.contentType)) {
      // JSON messages are stored whole — each row is re-parsed as one fragment.
      const processed = processJsonAppend(data, isInitialCreate);
      if (processed.length === 0) return null;
      const offset = nextOffset(meta.currentOffset, processed.length);
      this.store.insertMessage(offset, processed, now);
      this.store.setCurrentOffset(offset);
      meta.currentOffset = offset;
      return { offset, data: processed };
    }

    // Byte mode: a single oversized append is split across rows to stay under
    // the SQLite per-value limit; reads concatenate them back transparently.
    if (data.length <= MAX_CHUNK_BYTES) {
      const offset = nextOffset(meta.currentOffset, data.length);
      this.store.insertMessage(offset, data, now);
      this.store.setCurrentOffset(offset);
      meta.currentOffset = offset;
      return { offset, data };
    }

    let lastOffset = meta.currentOffset;
    for (let i = 0; i < data.length; i += MAX_CHUNK_BYTES) {
      const chunk = data.slice(i, Math.min(i + MAX_CHUNK_BYTES, data.length));
      lastOffset = nextOffset(lastOffset, chunk.length);
      this.store.insertMessage(lastOffset, chunk, now);
    }
    this.store.setCurrentOffset(lastOffset);
    meta.currentOffset = lastOffset;
    return { offset: lastOffset, data };
  }

  private closeOnly(): Response {
    const meta = this.getMeta();
    if (!meta) return textResponse(404, `Stream not found`);
    if (meta.softDeleted) return textResponse(410, `Stream is gone`);

    if (!meta.closed) {
      this.store.setClosed(null);
      this.notifyClosed();
    }

    const headers = baseHeaders();
    headers.set(STREAM_OFFSET_HEADER, meta.currentOffset);
    headers.set(STREAM_CLOSED_HEADER, `true`);
    return new Response(null, { status: 204, headers });
  }

  private closeWithProducer(producerId: string, epoch: number, seq: number): Response {
    const meta = this.getMeta();
    if (!meta) return textResponse(404, `Stream not found`);
    if (meta.softDeleted) return textResponse(410, `Stream is gone`);

    if (meta.closed) {
      if (
        meta.closedProducerId === producerId &&
        meta.closedEpoch === epoch &&
        meta.closedSeq === seq
      ) {
        const headers = baseHeaders();
        headers.set(STREAM_OFFSET_HEADER, meta.currentOffset);
        headers.set(STREAM_CLOSED_HEADER, `true`);
        headers.set(PRODUCER_EPOCH_HEADER, String(epoch));
        headers.set(PRODUCER_SEQ_HEADER, String(seq));
        return new Response(null, { status: 204, headers });
      }
      // Different producer closing an already-closed stream.
      const headers = baseHeaders();
      headers.set(`content-type`, `text/plain`);
      headers.set(STREAM_CLOSED_HEADER, `true`);
      headers.set(STREAM_OFFSET_HEADER, meta.currentOffset);
      return new Response(`Stream is closed`, { status: 409, headers });
    }

    const state = this.store.getProducer(producerId);
    const producerResult = validateProducer(state, producerId, epoch, seq, Date.now());

    if (producerResult.status !== `accepted`) {
      switch (producerResult.status) {
        case `stale_epoch`: {
          const headers = baseHeaders();
          headers.set(`content-type`, `text/plain`);
          headers.set(PRODUCER_EPOCH_HEADER, String(producerResult.currentEpoch));
          return new Response(`Stale producer epoch`, { status: 403, headers });
        }
        case `invalid_epoch_seq`:
          return textResponse(400, `New epoch must start with sequence 0`);
        case `sequence_gap`: {
          const headers = baseHeaders();
          headers.set(`content-type`, `text/plain`);
          headers.set(PRODUCER_EXPECTED_SEQ_HEADER, String(producerResult.expectedSeq));
          headers.set(PRODUCER_RECEIVED_SEQ_HEADER, String(producerResult.receivedSeq));
          return new Response(`Producer sequence gap`, { status: 409, headers });
        }
        case `duplicate`: {
          const headers = baseHeaders();
          headers.set(STREAM_OFFSET_HEADER, meta.currentOffset);
          headers.set(STREAM_CLOSED_HEADER, `true`);
          headers.set(PRODUCER_EPOCH_HEADER, String(epoch));
          headers.set(PRODUCER_SEQ_HEADER, String(producerResult.lastSeq));
          return new Response(null, { status: 204, headers });
        }
        default:
          return textResponse(500, `Internal server error`);
      }
    }

    this.store.putProducer(producerResult.producerId, producerResult.proposedState);
    this.store.setClosed({ producerId, epoch, seq });
    this.notifyClosed();

    const headers = baseHeaders();
    headers.set(STREAM_OFFSET_HEADER, meta.currentOffset);
    headers.set(STREAM_CLOSED_HEADER, `true`);
    headers.set(PRODUCER_EPOCH_HEADER, String(epoch));
    headers.set(PRODUCER_SEQ_HEADER, String(seq));
    return new Response(null, { status: 204, headers });
  }

  // ==========================================================================
  // GET - read (catch-up / long-poll / SSE)
  // ==========================================================================

  private async handleRead(path: string, url: URL, request: Request): Promise<Response> {
    const meta = this.getMeta();
    if (!meta) return textResponse(404, `Stream not found`);
    if (meta.softDeleted) return textResponse(410, `Stream is gone`);

    const offset = url.searchParams.get(OFFSET_QUERY_PARAM) ?? undefined;
    const live = url.searchParams.get(LIVE_QUERY_PARAM);
    const cursor = url.searchParams.get(CURSOR_QUERY_PARAM) ?? undefined;

    if (offset !== undefined) {
      if (offset === ``) return textResponse(400, `Empty offset parameter`);
      if (url.searchParams.getAll(OFFSET_QUERY_PARAM).length > 1) {
        return textResponse(400, `Multiple offset parameters not allowed`);
      }
      if (!GET_OFFSET_RE.test(offset)) return textResponse(400, `Invalid offset format`);
    }

    if ((live === `long-poll` || live === `sse`) && !offset) {
      return textResponse(400, `${live === `sse` ? `SSE` : `Long-poll`} requires offset parameter`);
    }

    if (live === `sse`) {
      const useBase64 = sseUsesBase64(meta.contentType);
      const sseOffset = offset === `now` ? meta.currentOffset : offset!;
      return this.handleSSE(meta, sseOffset, cursor, useBase64);
    }

    const effectiveOffset = offset === `now` ? meta.currentOffset : offset;

    // Catch-up offset=now: empty tail response (long-poll falls through to wait).
    if (offset === `now` && live !== `long-poll`) {
      const headers = baseHeaders();
      headers.set(STREAM_OFFSET_HEADER, meta.currentOffset);
      headers.set(STREAM_UP_TO_DATE_HEADER, `true`);
      headers.set(`cache-control`, `no-store`);
      if (meta.contentType) headers.set(`content-type`, meta.contentType);
      if (meta.closed) headers.set(STREAM_CLOSED_HEADER, `true`);
      const responseBody = isJsonMode(meta.contentType) ? `[]` : ``;
      return new Response(responseBody, { status: 200, headers });
    }

    let messages = this.read(effectiveOffset);
    let upToDate = true;
    this.store.touchAccess(Date.now());

    const clientIsCaughtUp =
      (effectiveOffset !== undefined && effectiveOffset === meta.currentOffset) || offset === `now`;

    if (live === `long-poll` && clientIsCaughtUp && messages.length === 0) {
      if (meta.closed) {
        const headers = baseHeaders();
        headers.set(STREAM_OFFSET_HEADER, meta.currentOffset);
        headers.set(STREAM_UP_TO_DATE_HEADER, `true`);
        headers.set(STREAM_CLOSED_HEADER, `true`);
        return new Response(null, { status: 204, headers });
      }

      const result = await this.waitForMessages(
        effectiveOffset ?? meta.currentOffset,
        LONG_POLL_TIMEOUT_MS,
      );
      this.store.touchAccess(Date.now());

      if (result.streamClosed) {
        const headers = baseHeaders();
        headers.set(STREAM_OFFSET_HEADER, effectiveOffset ?? meta.currentOffset);
        headers.set(STREAM_UP_TO_DATE_HEADER, `true`);
        headers.set(STREAM_CURSOR_HEADER, generateResponseCursor(cursor));
        headers.set(STREAM_CLOSED_HEADER, `true`);
        return new Response(null, { status: 204, headers });
      }

      if (result.timedOut) {
        const headers = baseHeaders();
        headers.set(STREAM_OFFSET_HEADER, effectiveOffset ?? meta.currentOffset);
        headers.set(STREAM_UP_TO_DATE_HEADER, `true`);
        headers.set(STREAM_CURSOR_HEADER, generateResponseCursor(cursor));
        const after = this.store.readMeta();
        if (after?.closed) headers.set(STREAM_CLOSED_HEADER, `true`);
        return new Response(null, { status: 204, headers });
      }

      messages = result.messages;
      upToDate = true;
    }

    const headers = baseHeaders();
    if (meta.contentType) headers.set(`content-type`, meta.contentType);

    const lastMessage = messages[messages.length - 1];
    const responseOffset = lastMessage?.offset ?? meta.currentOffset;
    headers.set(STREAM_OFFSET_HEADER, responseOffset);

    if (live === `long-poll`) {
      headers.set(STREAM_CURSOR_HEADER, generateResponseCursor(cursor));
    }
    if (upToDate) headers.set(STREAM_UP_TO_DATE_HEADER, `true`);

    const current = this.store.readMeta();
    const clientAtTail = responseOffset === current?.currentOffset;
    const closedAtTail = (current?.closed ?? false) && clientAtTail && upToDate;
    if (closedAtTail) headers.set(STREAM_CLOSED_HEADER, `true`);

    const startOffset = offset ?? `-1`;
    const closedSuffix = closedAtTail ? `:c` : ``;
    const etag = `"${b64utf8(path)}:${startOffset}:${responseOffset}${closedSuffix}"`;
    headers.set(`etag`, etag);

    const ifNoneMatch = request.headers.get(`if-none-match`);
    if (ifNoneMatch && ifNoneMatch === etag) {
      const h = baseHeaders();
      h.set(`etag`, etag);
      return new Response(null, { status: 304, headers: h });
    }

    const responseData = this.formatResponse(meta, messages);
    return new Response(toBody(responseData), { status: 200, headers });
  }

  private read(offset: string | undefined): StoredMessage[] {
    if (!offset || offset === `-1`) return this.store.messagesAfter(null);
    return this.store.messagesAfter(offset);
  }

  private formatResponse(meta: Meta, messages: StoredMessage[]): Uint8Array {
    if (isJsonMode(meta.contentType)) {
      return formatJsonMessages(messages);
    }
    const total = messages.reduce((sum, m) => sum + m.data.length, 0);
    const out = new Uint8Array(total);
    let pos = 0;
    for (const m of messages) {
      out.set(m.data, pos);
      pos += m.data.length;
    }
    return out;
  }

  // ==========================================================================
  // SSE
  // ==========================================================================

  private handleSSE(
    meta: Meta,
    initialOffset: string,
    cursor: string | undefined,
    useBase64: boolean,
  ): Response {
    const { readable, writable } = new TransformStream<Uint8Array, Uint8Array>();
    const writer = writable.getWriter();

    const headers = baseHeaders();
    headers.set(`content-type`, `text/event-stream`);
    headers.set(`cache-control`, `no-cache`);
    if (useBase64) headers.set(STREAM_SSE_DATA_ENCODING_HEADER, `base64`);

    const isJson = isJsonMode(meta.contentType);
    void this.sseLoop(writer, initialOffset, cursor, useBase64, isJson);

    return new Response(readable, { status: 200, headers });
  }

  private async sseLoop(
    writer: WritableStreamDefaultWriter<Uint8Array>,
    initialOffset: string,
    cursor: string | undefined,
    useBase64: boolean,
    isJson: boolean,
  ): Promise<void> {
    const write = (s: string) => writer.write(encoder.encode(s));
    let currentOffset = initialOffset;

    try {
      while (true) {
        const messages = this.read(currentOffset);
        const upToDate = true;
        this.store.touchAccess(Date.now());

        for (const message of messages) {
          let dataPayload: string;
          if (useBase64) {
            dataPayload = base64Bytes(message.data);
          } else if (isJson) {
            dataPayload = decoder.decode(formatJsonMessages([message]));
          } else {
            dataPayload = decoder.decode(message.data);
          }
          await write(`event: data\n`);
          await write(encodeSSEData(dataPayload));
          currentOffset = message.offset;
        }

        const meta = this.store.readMeta();
        if (!meta) break;
        const controlOffset = messages[messages.length - 1]?.offset ?? meta.currentOffset;
        const streamIsClosed = meta.closed;
        const clientAtTail = controlOffset === meta.currentOffset;

        const controlData: Record<string, string | boolean> = {
          [SSE_OFFSET_FIELD]: controlOffset,
        };
        if (streamIsClosed && clientAtTail) {
          controlData[SSE_CLOSED_FIELD] = true;
        } else {
          controlData[SSE_CURSOR_FIELD] = generateResponseCursor(cursor);
          if (upToDate) controlData[SSE_UP_TO_DATE_FIELD] = true;
        }
        await write(`event: control\n`);
        await write(encodeSSEData(JSON.stringify(controlData)));

        if (streamIsClosed && clientAtTail) break;
        currentOffset = controlOffset;

        if (upToDate) {
          if (meta.closed) {
            await write(`event: control\n`);
            await write(
              encodeSSEData(
                JSON.stringify({ [SSE_OFFSET_FIELD]: currentOffset, [SSE_CLOSED_FIELD]: true }),
              ),
            );
            break;
          }

          const result = await this.waitForMessages(currentOffset, LONG_POLL_TIMEOUT_MS);
          this.store.touchAccess(Date.now());

          if (result.streamClosed && result.messages.length === 0) {
            await write(`event: control\n`);
            await write(
              encodeSSEData(
                JSON.stringify({ [SSE_OFFSET_FIELD]: currentOffset, [SSE_CLOSED_FIELD]: true }),
              ),
            );
            break;
          }

          if (result.timedOut) {
            const after = this.store.readMeta();
            if (after?.closed) {
              await write(`event: control\n`);
              await write(
                encodeSSEData(
                  JSON.stringify({ [SSE_OFFSET_FIELD]: currentOffset, [SSE_CLOSED_FIELD]: true }),
                ),
              );
              break;
            }
            await write(
              `event: control\n` +
                encodeSSEData(
                  JSON.stringify({
                    [SSE_OFFSET_FIELD]: currentOffset,
                    [SSE_CURSOR_FIELD]: generateResponseCursor(cursor),
                    [SSE_UP_TO_DATE_FIELD]: true,
                  }),
                ),
            );
          }
        }
      }
    } catch {
      // Client disconnected (write rejected) or stream error: stop the loop.
    } finally {
      try {
        await writer.close();
      } catch {
        // already closed
      }
    }
  }

  // ==========================================================================
  // HEAD
  // ==========================================================================

  private handleHead(path: string): Response {
    const meta = this.getMeta();
    if (!meta) return new Response(null, { status: 404, headers: this.textHeaders() });
    if (meta.softDeleted) return new Response(null, { status: 410, headers: this.textHeaders() });

    const headers = baseHeaders();
    headers.set(STREAM_OFFSET_HEADER, meta.currentOffset);
    headers.set(`cache-control`, `no-store`);
    if (meta.contentType) headers.set(`content-type`, meta.contentType);
    if (meta.closed) headers.set(STREAM_CLOSED_HEADER, `true`);
    if (meta.ttlSeconds !== null) headers.set(STREAM_TTL_HEADER, String(meta.ttlSeconds));
    if (meta.expiresAt) headers.set(STREAM_EXPIRES_AT_HEADER, meta.expiresAt);

    const closedSuffix = meta.closed ? `:c` : ``;
    headers.set(`etag`, `"${b64utf8(path)}:-1:${meta.currentOffset}${closedSuffix}"`);

    return new Response(null, { status: 200, headers });
  }

  private textHeaders(): Headers {
    const h = baseHeaders();
    h.set(`content-type`, `text/plain`);
    return h;
  }

  // ==========================================================================
  // DELETE
  // ==========================================================================

  private async handleDelete(path: string): Promise<Response> {
    const meta = this.getMeta();
    if (!meta) return textResponse(404, `Stream not found`);
    if (meta.softDeleted) return textResponse(410, `Stream is gone`);

    if (meta.refCount > 0) {
      this.store.setSoftDeleted();
      return new Response(null, { status: 204, headers: baseHeaders() });
    }

    await this.cascadeDelete(meta);
    return new Response(null, { status: 204, headers: baseHeaders() });
  }

  private async cascadeDelete(meta: Meta): Promise<void> {
    const parent = meta.forkedFrom;
    this.deleteStreamData();
    try {
      await this.ctx.storage.deleteAlarm();
    } catch {
      // no alarm set
    }
    // If this stream was itself a fork, release the reference on its source so
    // a soft-deleted source can be garbage-collected once its last fork is gone.
    if (parent) {
      try {
        await this.env.STREAMS.getByName(parent).releaseFork();
      } catch {
        // best-effort cascade
      }
    }
  }

  // ==========================================================================
  // Forks (cross-DO via RPC; copy-on-fork so reads stay local)
  // ==========================================================================

  private async createFork(
    path: string,
    opts: {
      contentType?: string;
      ttlSeconds?: number;
      expiresAt?: string;
      initialData?: Uint8Array;
      closed: boolean;
      forkedFrom: string;
      forkOffset?: string;
      forkSubOffset?: number;
    },
  ): Promise<Meta> {
    // Idempotency / conflict check against the target's own existing meta.
    const existing = this.store.readMeta();
    if (existing) {
      if (this.isExpired(existing)) {
        this.deleteStreamData();
      } else if (existing.softDeleted) {
        throw new Error(`Stream has active forks — path cannot be reused: ${path}`);
      } else {
        const ctMatch =
          (normalizeContentType(opts.contentType) || `application/octet-stream`) ===
          (normalizeContentType(existing.contentType) || `application/octet-stream`);
        const ttlMatch = (opts.ttlSeconds ?? null) === existing.ttlSeconds;
        const expMatch = (opts.expiresAt ?? null) === existing.expiresAt;
        const closedMatch = opts.closed === existing.closed;
        const forkedFromMatch = opts.forkedFrom === existing.forkedFrom;
        const forkOffsetMatch =
          opts.forkOffset === undefined || opts.forkOffset === existing.forkOffset;
        const subMatch = (opts.forkSubOffset ?? 0) === (existing.forkSubOffset ?? 0);
        if (
          ctMatch &&
          ttlMatch &&
          expMatch &&
          closedMatch &&
          forkedFromMatch &&
          forkOffsetMatch &&
          subMatch
        ) {
          return existing;
        }
        throw new Error(`Stream already exists with different configuration: ${path}`);
      }
    }

    // Resolve source data over RPC (increments the source refcount on success).
    const sourceStub = this.env.STREAMS.getByName(opts.forkedFrom);
    const result = await sourceStub.exportFork({
      forkOffset: opts.forkOffset,
      forkSubOffset: opts.forkSubOffset,
      requestedContentType: opts.contentType ?? null,
    });

    if (!result.ok) {
      switch (result.error) {
        case `not_found`:
          throw new Error(`Source stream not found`);
        case `soft_deleted`:
          throw new Error(`source stream has active forks`);
        case `content_type_mismatch`:
          throw new Error(`Content-type mismatch with source stream`);
        case `invalid_offset`:
          throw new Error(`Invalid fork offset`);
        case `invalid_sub_offset`:
          throw new Error(`Invalid fork sub-offset`);
      }
    }

    try {
      const now = Date.now();
      let contentType = opts.contentType;
      if (!contentType || contentType.trim() === ``) {
        contentType = result.contentType ?? undefined;
      }
      const expiry = this.resolveForkExpiry(opts, result.ttlSeconds, result.expiresAt);

      const meta: Meta = {
        path,
        contentType: contentType ?? null,
        currentOffset: result.forkOffset,
        closed: opts.closed,
        closedProducerId: null,
        closedEpoch: null,
        closedSeq: null,
        lastSeq: null,
        ttlSeconds: expiry.ttlSeconds,
        expiresAt: expiry.expiresAt,
        createdAt: now,
        lastAccessedAt: now,
        softDeleted: false,
        refCount: 0,
        forkedFrom: opts.forkedFrom,
        forkOffset: result.forkOffset,
        forkSubOffset: null,
      };
      this.store.putMeta(meta);

      // Copy inherited messages with their original offsets (copy-on-fork).
      for (const m of result.messages) {
        this.store.insertMessage(m.offset, toU8(m.data), now);
      }

      // Materialize the sub-offset prefix as the fork's first own message.
      if (result.subOffsetPrefix) {
        const prefixData = toU8(result.subOffsetPrefix.data);
        const offset = nextOffset(meta.currentOffset, prefixData.length);
        this.store.insertMessage(offset, prefixData, now);
        meta.currentOffset = offset;
        meta.forkSubOffset = opts.forkSubOffset ?? null;
        this.store.putMeta(meta);
      }

      if (opts.initialData && opts.initialData.length > 0) {
        this.appendToStream(meta, opts.initialData, true);
      }

      return meta;
    } catch (err) {
      // Roll back the source reference if local materialization fails.
      try {
        await sourceStub.releaseFork();
      } catch {
        // best-effort
      }
      throw err;
    }
  }

  private resolveForkExpiry(
    opts: { ttlSeconds?: number; expiresAt?: string },
    srcTtl: number | null,
    srcExpires: string | null,
  ): { ttlSeconds: number | null; expiresAt: string | null } {
    if (opts.ttlSeconds !== undefined) return { ttlSeconds: opts.ttlSeconds, expiresAt: null };
    if (opts.expiresAt) return { ttlSeconds: null, expiresAt: opts.expiresAt };
    if (srcTtl !== null) return { ttlSeconds: srcTtl, expiresAt: null };
    if (srcExpires) return { ttlSeconds: null, expiresAt: srcExpires };
    return { ttlSeconds: null, expiresAt: null };
  }

  private resolveForkSubOffset(forkOffset: string, subOffset: number, isJson: boolean): Uint8Array {
    const first = this.store.firstMessageAfter(forkOffset);
    if (!first) throw new Error(`Invalid fork sub-offset: no data past forkOffset`);
    if (isJson) {
      const text = decoder.decode(first.data);
      const trimmed = text.endsWith(`,`) ? text.slice(0, -1) : text;
      let values: Array<unknown>;
      try {
        values = JSON.parse(`[${trimmed}]`) as Array<unknown>;
      } catch {
        throw new Error(`Invalid fork sub-offset: source JSON is unparseable`);
      }
      if (subOffset > values.length) {
        throw new Error(`Invalid fork sub-offset: overshoots source message count`);
      }
      const prefix = values.slice(0, subOffset).map((v) => JSON.stringify(v));
      return encoder.encode(prefix.join(`,`) + `,`);
    }
    if (subOffset > first.data.length) {
      throw new Error(`Invalid fork sub-offset: overshoots source message length`);
    }
    return first.data.slice(0, subOffset);
  }

  /**
   * RPC: export this stream's inherited prefix for a new fork and take a
   * reference. Validation runs before the refcount bump so a rejected fork never
   * leaks a reference. Returns the inherited messages (copy-on-fork).
   */
  async exportFork(req: {
    forkOffset?: string;
    forkSubOffset?: number;
    requestedContentType?: string | null;
  }): Promise<ExportForkResult> {
    const meta = this.getMeta();
    if (!meta) return { ok: false, error: `not_found` };
    if (meta.softDeleted) return { ok: false, error: `soft_deleted` };

    if (
      req.requestedContentType &&
      req.requestedContentType.trim() !== `` &&
      normalizeContentType(req.requestedContentType) !== normalizeContentType(meta.contentType)
    ) {
      return { ok: false, error: `content_type_mismatch` };
    }

    const forkOffset = req.forkOffset ?? meta.currentOffset;
    if (forkOffset < ZERO_OFFSET || meta.currentOffset < forkOffset) {
      return { ok: false, error: `invalid_offset` };
    }

    let subOffsetPrefix: { data: Uint8Array } | null = null;
    if (req.forkSubOffset && req.forkSubOffset > 0) {
      try {
        const data = this.resolveForkSubOffset(
          forkOffset,
          req.forkSubOffset,
          isJsonMode(meta.contentType),
        );
        subOffsetPrefix = { data };
      } catch {
        return { ok: false, error: `invalid_sub_offset` };
      }
    }

    const inherited = this.store.messagesUpTo(forkOffset);

    // Take the reference only now that the fork is guaranteed to succeed.
    this.store.setRefCount(meta.refCount + 1);

    return {
      ok: true,
      contentType: meta.contentType,
      ttlSeconds: meta.ttlSeconds,
      expiresAt: meta.expiresAt,
      forkOffset,
      messages: inherited.map((m) => ({ offset: m.offset, data: m.data })),
      subOffsetPrefix,
    };
  }

  /**
   * RPC: release one fork reference. When the count reaches zero and this stream
   * is already soft-deleted, fully delete it and cascade the release upstream.
   */
  async releaseFork(): Promise<void> {
    const meta = this.store.readMeta();
    if (!meta) return;
    const newCount = Math.max(0, meta.refCount - 1);
    this.store.setRefCount(newCount);
    if (newCount === 0 && meta.softDeleted) {
      const parent = meta.forkedFrom;
      this.deleteStreamData();
      try {
        await this.ctx.storage.deleteAlarm();
      } catch {
        // no alarm
      }
      if (parent) {
        try {
          await this.env.STREAMS.getByName(parent).releaseFork();
        } catch {
          // best-effort cascade
        }
      }
    }
  }

  // ==========================================================================
  // Live-read waiters (in-memory; valid while the request pins the DO)
  // ==========================================================================

  private waitForMessages(offset: string, timeoutMs: number): Promise<WaitResult> {
    const existing = this.read(offset);
    if (existing.length > 0) {
      return Promise.resolve({ messages: existing, timedOut: false });
    }
    const meta = this.store.readMeta();
    if (meta?.closed && offset === meta.currentOffset) {
      return Promise.resolve({ messages: [], timedOut: false, streamClosed: true });
    }

    return new Promise<WaitResult>((resolve) => {
      const waiter: Waiter = {
        offset,
        deliver: (msgs) => {
          clearTimeout(waiter.timeout);
          this.waiters.delete(waiter);
          const m = this.store.readMeta();
          const streamClosed = m?.closed && msgs.length === 0 ? true : undefined;
          resolve({ messages: msgs, timedOut: false, streamClosed });
        },
        timeout: setTimeout(() => {
          this.waiters.delete(waiter);
          const m = this.store.readMeta();
          resolve({ messages: [], timedOut: true, streamClosed: m?.closed ?? false });
        }, timeoutMs),
      };
      this.waiters.add(waiter);
    });
  }

  private notifyAppend(): void {
    for (const w of [...this.waiters]) {
      const msgs = this.read(w.offset);
      if (msgs.length > 0) w.deliver(msgs);
    }
  }

  private notifyClosed(): void {
    for (const w of [...this.waiters]) w.deliver([]);
  }

  private cancelWaiters(): void {
    for (const w of [...this.waiters]) {
      clearTimeout(w.timeout);
      w.deliver([]);
    }
    this.waiters.clear();
  }

  // ==========================================================================
  // TTL alarm (active cleanup; lazy expiry on access is the primary mechanism)
  // ==========================================================================

  private async scheduleExpiryAlarm(meta: Meta): Promise<void> {
    let when: number | undefined;
    if (meta.expiresAt) {
      const t = new Date(meta.expiresAt).getTime();
      if (Number.isFinite(t)) when = t;
    } else if (meta.ttlSeconds !== null) {
      when = meta.lastAccessedAt + meta.ttlSeconds * 1000;
    }
    if (when !== undefined) {
      try {
        await this.ctx.storage.setAlarm(when);
      } catch {
        // best-effort
      }
    }
  }

  async alarm(): Promise<void> {
    const meta = this.store.readMeta();
    if (!meta) return;
    if (this.isExpired(meta)) {
      if (meta.refCount > 0) {
        this.store.setSoftDeleted();
      } else {
        this.deleteStreamData();
      }
      return;
    }
    // Not yet expired (sliding window moved): reschedule.
    await this.scheduleExpiryAlarm(meta);
  }
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);

    if (url.pathname === `/` || url.pathname === `/health`) {
      const headers = baseHeaders();
      headers.set(`content-type`, `application/json`);
      return new Response(
        JSON.stringify({ name: `durable-streams-durable-object`, status: `ok` }),
        { headers },
      );
    }

    if (!url.pathname.startsWith(STREAM_PREFIX) || url.pathname.length === STREAM_PREFIX.length) {
      return textResponse(404, `Use /v1/stream/{stream-id} for Durable Streams requests.`);
    }

    const stub = env.STREAMS.getByName(url.pathname);
    return stub.fetch(request);
  },
};
