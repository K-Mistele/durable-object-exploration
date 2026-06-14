import { createStreamDB, isControlEvent } from "@durable-streams/state/db";
import type { ChangeEvent, ControlEvent, StateEvent } from "@durable-streams/state";
import { gitRangeDiffStateSchema } from "@durable-object-exploration/git-range-diff-db";

const DEFAULT_STREAM_ROOT = "https://api.electric-sql.cloud/v1/stream/svc-wicked-coral-okz5g89r4f";
const DEFAULT_STREAM_ID = "workspaces/durable-object-exploration/repos/synclayer/refs/main";

export const streamRoot = import.meta.env.VITE_ELECTRIC_STREAM_ROOT ?? DEFAULT_STREAM_ROOT;
export const streamId = import.meta.env.VITE_STREAM_ID ?? DEFAULT_STREAM_ID;
export const bearerToken = import.meta.env.VITE_ELECTRIC_STREAM_BEARER_TOKEN ?? "";
export const streamUrl = `${streamRoot.replace(/\/+$/, "")}/${streamId.replace(/^\/+/, "")}`;

export type ConnectionStatus = "connecting" | "live" | "error";

/**
 * A single low-level item observed flowing through the StreamDB consumer,
 * annotated with the batch + offset metadata a protocol debugger cares about.
 */
export type StreamLogEntry = {
  seq: number;
  batch: number;
  offset: string;
  upToDate: boolean;
  receivedAt: number;
  kind: "change" | "control";
  event: StateEvent;
};

export type StreamStore = {
  status: ConnectionStatus;
  error?: string;
  entries: StreamLogEntry[];
  batches: number;
  lastOffset?: string;
  upToDate: boolean;
};

type Listener = () => void;

const listeners = new Set<Listener>();

// A new object reference is published on every change so useSyncExternalStore
// actually re-renders. (The previous implementation mutated a single array in
// place, so React's Object.is snapshot check never detected new events.)
let store: StreamStore = {
  status: "connecting",
  entries: [],
  batches: 0,
  upToDate: false,
};

function emit() {
  for (const listener of listeners) listener();
}

function setStore(patch: Partial<StreamStore>) {
  store = { ...store, ...patch };
  emit();
}

export function subscribe(listener: Listener) {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

export function getStore() {
  return store;
}

let seq = 0;
let batchIndex = 0;

export const db = createStreamDB({
  streamOptions: {
    url: streamUrl,
    headers: bearerToken ? { Authorization: `Bearer ${bearerToken}` } : undefined,
    contentType: "application/json",
  },
  live: "sse",
  state: gitRangeDiffStateSchema,
  onBatch: (batch) => {
    const offset = String(batch.offset);
    const receivedAt = Date.now();
    const newEntries: StreamLogEntry[] = batch.items.map((item) => ({
      seq: seq++,
      batch: batchIndex,
      offset,
      upToDate: batch.upToDate,
      receivedAt,
      kind: isControlEvent(item as StateEvent) ? "control" : "change",
      event: item as StateEvent,
    }));
    batchIndex += 1;
    setStore({
      entries: newEntries.length ? store.entries.concat(newEntries) : store.entries,
      batches: store.batches + 1,
      lastOffset: offset,
      upToDate: batch.upToDate,
      // Don't downgrade a confirmed error; otherwise reflect catch-up vs live tail.
      status: store.status === "error" ? "error" : batch.upToDate ? "live" : "connecting",
    });
  },
});

export const preloadPromise = (async () => {
  try {
    await db.preload();
    setStore({ status: store.status === "error" ? "error" : "live" });
  } catch (err) {
    setStore({ status: "error", error: err instanceof Error ? err.message : String(err) });
  }
})();

export function isChange(entry: StreamLogEntry): entry is StreamLogEntry & { event: ChangeEvent } {
  return entry.kind === "change";
}

export function isControl(entry: StreamLogEntry): entry is StreamLogEntry & { event: ControlEvent } {
  return entry.kind === "control";
}
