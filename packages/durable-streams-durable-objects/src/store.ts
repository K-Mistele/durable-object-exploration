/**
 * Single-stream SQLite storage layer for one Durable Object.
 *
 * Each Durable Object owns exactly one stream, so there is no path -> stream map:
 * the stream "exists" iff a row is present in the single-row `meta` table.
 * Messages are stored one row per append (the post-JSON-processing bytes), with
 * each row's `offset` being the offset AFTER that message. Producer idempotency
 * state lives in its own table. This layer is pure CRUD; all protocol
 * orchestration (validation order, JSON, producers, forks, live reads) lives in
 * the Durable Object and is naturally atomic because the runtime serializes
 * requests and SQL writes coalesce between awaits.
 */

import type { ProducerState } from "./protocol/producer";

export interface StoredMessage {
  data: Uint8Array;
  offset: string;
  timestamp: number;
}

export interface Meta {
  path: string;
  contentType: string | null;
  currentOffset: string;
  closed: boolean;
  closedProducerId: string | null;
  closedEpoch: number | null;
  closedSeq: number | null;
  lastSeq: string | null;
  ttlSeconds: number | null;
  expiresAt: string | null;
  createdAt: number;
  lastAccessedAt: number;
  softDeleted: boolean;
  refCount: number;
  forkedFrom: string | null;
  forkOffset: string | null;
  forkSubOffset: number | null;
}

export function toU8(value: unknown): Uint8Array {
  if (value instanceof Uint8Array) return value;
  if (value instanceof ArrayBuffer) return new Uint8Array(value);
  // Fallback for ArrayBufferView-shaped values.
  if (ArrayBuffer.isView(value)) {
    const v = value as ArrayBufferView;
    return new Uint8Array(v.buffer, v.byteOffset, v.byteLength);
  }
  return new Uint8Array(0);
}

interface MetaRow extends Record<string, SqlStorageValue> {
  path: string;
  content_type: string | null;
  current_offset: string;
  closed: number;
  closed_producer_id: string | null;
  closed_epoch: number | null;
  closed_seq: number | null;
  last_seq: string | null;
  ttl_seconds: number | null;
  expires_at: string | null;
  created_at: number;
  last_accessed_at: number;
  soft_deleted: number;
  ref_count: number;
  forked_from: string | null;
  fork_offset: string | null;
  fork_sub_offset: number | null;
}

interface MessageRow extends Record<string, SqlStorageValue> {
  offset: string;
  data: ArrayBuffer;
  ts: number;
}

interface ProducerRow extends Record<string, SqlStorageValue> {
  epoch: number;
  last_seq: number;
  last_updated: number;
}

export class StreamStore {
  constructor(private readonly sql: SqlStorage) {}

  initSchema(): void {
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS meta (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        path TEXT NOT NULL,
        content_type TEXT,
        current_offset TEXT NOT NULL,
        closed INTEGER NOT NULL DEFAULT 0,
        closed_producer_id TEXT,
        closed_epoch INTEGER,
        closed_seq INTEGER,
        last_seq TEXT,
        ttl_seconds INTEGER,
        expires_at TEXT,
        created_at INTEGER NOT NULL,
        last_accessed_at INTEGER NOT NULL,
        soft_deleted INTEGER NOT NULL DEFAULT 0,
        ref_count INTEGER NOT NULL DEFAULT 0,
        forked_from TEXT,
        fork_offset TEXT,
        fork_sub_offset INTEGER
      );
      CREATE TABLE IF NOT EXISTS messages (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        offset TEXT NOT NULL,
        data BLOB NOT NULL,
        ts INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_messages_offset ON messages(offset);
      CREATE TABLE IF NOT EXISTS producers (
        producer_id TEXT PRIMARY KEY,
        epoch INTEGER NOT NULL,
        last_seq INTEGER NOT NULL,
        last_updated INTEGER NOT NULL
      );
    `);
  }

  // --- Meta -----------------------------------------------------------------

  /** Read the raw meta row without applying expiry. Undefined if no stream. */
  readMeta(): Meta | undefined {
    const rows = this.sql.exec<MetaRow>(`SELECT * FROM meta WHERE id = 1`).toArray();
    const row = rows[0];
    if (!row) return undefined;
    return {
      path: row.path,
      contentType: row.content_type,
      currentOffset: row.current_offset,
      closed: row.closed !== 0,
      closedProducerId: row.closed_producer_id,
      closedEpoch: row.closed_epoch,
      closedSeq: row.closed_seq,
      lastSeq: row.last_seq,
      ttlSeconds: row.ttl_seconds,
      expiresAt: row.expires_at,
      createdAt: row.created_at,
      lastAccessedAt: row.last_accessed_at,
      softDeleted: row.soft_deleted !== 0,
      refCount: row.ref_count,
      forkedFrom: row.forked_from,
      forkOffset: row.fork_offset,
      forkSubOffset: row.fork_sub_offset,
    };
  }

  putMeta(meta: Meta): void {
    this.sql.exec(
      `INSERT OR REPLACE INTO meta (
        id, path, content_type, current_offset, closed,
        closed_producer_id, closed_epoch, closed_seq, last_seq,
        ttl_seconds, expires_at, created_at, last_accessed_at,
        soft_deleted, ref_count, forked_from, fork_offset, fork_sub_offset
      ) VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      meta.path,
      meta.contentType,
      meta.currentOffset,
      meta.closed ? 1 : 0,
      meta.closedProducerId,
      meta.closedEpoch,
      meta.closedSeq,
      meta.lastSeq,
      meta.ttlSeconds,
      meta.expiresAt,
      meta.createdAt,
      meta.lastAccessedAt,
      meta.softDeleted ? 1 : 0,
      meta.refCount,
      meta.forkedFrom,
      meta.forkOffset,
      meta.forkSubOffset,
    );
  }

  touchAccess(now: number): void {
    this.sql.exec(`UPDATE meta SET last_accessed_at = ? WHERE id = 1`, now);
  }

  setCurrentOffset(offset: string): void {
    this.sql.exec(`UPDATE meta SET current_offset = ? WHERE id = 1`, offset);
  }

  setLastSeq(seq: string): void {
    this.sql.exec(`UPDATE meta SET last_seq = ? WHERE id = 1`, seq);
  }

  setClosed(closedBy: { producerId: string; epoch: number; seq: number } | null): void {
    if (closedBy) {
      this.sql.exec(
        `UPDATE meta SET closed = 1, closed_producer_id = ?, closed_epoch = ?, closed_seq = ? WHERE id = 1`,
        closedBy.producerId,
        closedBy.epoch,
        closedBy.seq,
      );
    } else {
      this.sql.exec(`UPDATE meta SET closed = 1 WHERE id = 1`);
    }
  }

  setSoftDeleted(): void {
    this.sql.exec(`UPDATE meta SET soft_deleted = 1 WHERE id = 1`);
  }

  setRefCount(n: number): void {
    this.sql.exec(`UPDATE meta SET ref_count = ? WHERE id = 1`, n);
  }

  /** Remove all stream data; the stream no longer exists after this. */
  deleteStream(): void {
    this.sql.exec(`DELETE FROM messages`);
    this.sql.exec(`DELETE FROM producers`);
    this.sql.exec(`DELETE FROM meta`);
  }

  // --- Messages -------------------------------------------------------------

  /** Insert a message with an explicit offset (used for appends and fork copies). */
  insertMessage(offset: string, data: Uint8Array, ts: number): void {
    this.sql.exec(`INSERT INTO messages (offset, data, ts) VALUES (?, ?, ?)`, offset, data, ts);
  }

  /** Messages with offset strictly greater than `after`, or all when `after` is null. */
  messagesAfter(after: string | null): StoredMessage[] {
    const rows =
      after === null
        ? this.sql.exec<MessageRow>(`SELECT offset, data, ts FROM messages ORDER BY seq`).toArray()
        : this.sql
            .exec<MessageRow>(
              `SELECT offset, data, ts FROM messages WHERE offset > ? ORDER BY seq`,
              after,
            )
            .toArray();
    return rows.map((r) => ({ offset: r.offset, data: toU8(r.data), timestamp: r.ts }));
  }

  /** Messages with offset <= `upTo`, ordered (used to export a fork prefix). */
  messagesUpTo(upTo: string): StoredMessage[] {
    const rows = this.sql
      .exec<MessageRow>(`SELECT offset, data, ts FROM messages WHERE offset <= ? ORDER BY seq`, upTo)
      .toArray();
    return rows.map((r) => ({ offset: r.offset, data: toU8(r.data), timestamp: r.ts }));
  }

  /** The first message strictly after `after` (used for fork sub-offset slicing). */
  firstMessageAfter(after: string): StoredMessage | undefined {
    const rows = this.sql
      .exec<MessageRow>(
        `SELECT offset, data, ts FROM messages WHERE offset > ? ORDER BY seq LIMIT 1`,
        after,
      )
      .toArray();
    const r = rows[0];
    if (!r) return undefined;
    return { offset: r.offset, data: toU8(r.data), timestamp: r.ts };
  }

  // --- Producers ------------------------------------------------------------

  getProducer(producerId: string): ProducerState | undefined {
    const rows = this.sql
      .exec<ProducerRow>(
        `SELECT epoch, last_seq, last_updated FROM producers WHERE producer_id = ?`,
        producerId,
      )
      .toArray();
    const r = rows[0];
    if (!r) return undefined;
    return { epoch: r.epoch, lastSeq: r.last_seq, lastUpdated: r.last_updated };
  }

  putProducer(producerId: string, state: ProducerState): void {
    this.sql.exec(
      `INSERT OR REPLACE INTO producers (producer_id, epoch, last_seq, last_updated) VALUES (?, ?, ?, ?)`,
      producerId,
      state.epoch,
      state.lastSeq,
      state.lastUpdated,
    );
  }
}
