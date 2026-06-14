import { useMemo, useState } from "react";
import { useNavigate, useSearch } from "@tanstack/react-router";
import type { ChangeEvent } from "@durable-streams/state";
import { useStreamStore } from "../hooks";
import { isChange, streamId, streamUrl, type StreamLogEntry } from "../stream";
import {
  Badge,
  channelColor,
  entryChannel,
  entrySummary,
  operationColor,
  relativeTime,
} from "../ui";

function operationOf(entry: StreamLogEntry): string | undefined {
  if (isChange(entry)) return (entry.event as ChangeEvent).headers.operation;
  return undefined;
}

function DefRow({ label, value }: { label: string; value: React.ReactNode }) {
  if (value === undefined || value === null || value === "") return null;
  return (
    <div className="def-row">
      <dt>{label}</dt>
      <dd>{value}</dd>
    </div>
  );
}

function EntryDetail({ entry }: { entry: StreamLogEntry }) {
  const channel = entryChannel(entry);
  const change = isChange(entry) ? (entry.event as ChangeEvent) : undefined;
  const headers = (entry.event as { headers?: Record<string, unknown> }).headers ?? {};

  return (
    <div className="detail">
      <div className="detail-head">
        <div className="detail-title">
          <Badge color={channelColor(channel)}>{channel}</Badge>
          {change ? (
            <Badge color={operationColor(change.headers.operation)}>{change.headers.operation}</Badge>
          ) : null}
          <code className="detail-key">{change?.key ?? "—"}</code>
        </div>
        <button
          type="button"
          className="ghost-btn"
          onClick={() => navigator.clipboard?.writeText(JSON.stringify(entry.event, null, 2))}
        >
          Copy JSON
        </button>
      </div>

      <dl className="def-grid">
        <DefRow label="Seq" value={`#${entry.seq}`} />
        <DefRow label="Batch" value={`#${entry.batch}`} />
        <DefRow label="Offset" value={<code>{entry.offset}</code>} />
        <DefRow label="Up to date" value={entry.upToDate ? "yes" : "no (catch-up)"} />
        <DefRow label="Received" value={new Date(entry.receivedAt).toLocaleTimeString()} />
        <DefRow label="Operation" value={change ? change.headers.operation : "—"} />
        <DefRow label="txid" value={headers.txid ? <code>{String(headers.txid)}</code> : undefined} />
        <DefRow label="Server time" value={headers.timestamp ? String(headers.timestamp) : undefined} />
        <DefRow label="From" value={headers.from ? <code>{String(headers.from)}</code> : undefined} />
      </dl>

      {change?.value ? (
        <section className="detail-section">
          <h3>value</h3>
          <pre className="json-block">{JSON.stringify(change.value, null, 2)}</pre>
        </section>
      ) : null}

      {change?.old_value ? (
        <section className="detail-section">
          <h3>old_value</h3>
          <pre className="json-block">{JSON.stringify(change.old_value, null, 2)}</pre>
        </section>
      ) : null}

      <section className="detail-section">
        <h3>raw event</h3>
        <pre className="json-block">{JSON.stringify(entry.event, null, 2)}</pre>
      </section>
    </div>
  );
}

export function EventsPage() {
  const store = useStreamStore();
  const search = useSearch({ from: "/" });
  const navigate = useNavigate({ from: "/" });

  const [query, setQuery] = useState("");
  const [channelFilter, setChannelFilter] = useState<string | undefined>();
  const [opFilter, setOpFilter] = useState<string | undefined>();

  const channelCounts = useMemo(() => {
    const counts = new Map<string, number>();
    for (const entry of store.entries) {
      const channel = entryChannel(entry);
      counts.set(channel, (counts.get(channel) ?? 0) + 1);
    }
    return [...counts.entries()].sort((a, b) => b[1] - a[1]);
  }, [store.entries]);

  const filtered = useMemo(() => {
    const needle = query.trim().toLowerCase();
    return store.entries.filter((entry) => {
      if (channelFilter && entryChannel(entry) !== channelFilter) return false;
      if (opFilter && operationOf(entry) !== opFilter) return false;
      if (!needle) return true;
      const change = isChange(entry) ? (entry.event as ChangeEvent) : undefined;
      const haystack = `${entryChannel(entry)} ${change?.key ?? ""} ${entrySummary(entry)}`.toLowerCase();
      return haystack.includes(needle);
    });
  }, [store.entries, query, channelFilter, opFilter]);

  const newestFirst = useMemo(() => [...filtered].reverse(), [filtered]);

  // Selection lives in the URL (?seq=). Falls back to the newest visible entry.
  const selected =
    store.entries.find((entry) => entry.seq === search.seq) ?? newestFirst[0];

  const select = (seq: number) =>
    navigate({ search: (prev) => ({ ...prev, seq }), replace: true });

  return (
    <main className="page events-page">
      <section className="hero-card">
        <div>
          <p className="eyebrow">Event Inspector</p>
          <h2>{streamId}</h2>
          <p className="stream-url">{streamUrl}</p>
        </div>
        <div className="stat-strip">
          <span>
            <strong>{store.entries.length}</strong> events
          </span>
          <span>
            <strong>{store.batches}</strong> batches
          </span>
          <span>
            <strong>{store.upToDate ? "yes" : "no"}</strong> up to date
          </span>
          <span title={store.lastOffset}>
            <strong className="offset-strong">{store.lastOffset ?? "—"}</strong> offset
          </span>
        </div>
      </section>

      {store.error ? <section className="error-card">StreamDB error: {store.error}</section> : null}

      <section className="panel events-panel">
        <div className="filter-bar">
          <input
            className="search-input"
            placeholder="Filter by key, type, or summary…"
            value={query}
            onChange={(event) => setQuery(event.target.value)}
          />
          <div className="chips">
            <button
              type="button"
              className={channelFilter ? "chip" : "chip active"}
              onClick={() => setChannelFilter(undefined)}
            >
              all · {store.entries.length}
            </button>
            {channelCounts.map(([channel, count]) => (
              <button
                key={channel}
                type="button"
                className={channelFilter === channel ? "chip active" : "chip"}
                style={{ "--chip-color": channelColor(channel) } as React.CSSProperties}
                onClick={() => setChannelFilter(channelFilter === channel ? undefined : channel)}
              >
                {channel} · {count}
              </button>
            ))}
          </div>
          {opFilter ? (
            <button type="button" className="chip active" onClick={() => setOpFilter(undefined)}>
              op: {opFilter} ✕
            </button>
          ) : null}
        </div>

        <div className="events-grid">
          <div className="event-list">
            {newestFirst.length === 0 ? (
              <div className="list-empty">
                {store.status === "connecting" ? "Connecting to stream…" : "No events match the current filters."}
              </div>
            ) : (
              newestFirst.map((entry) => {
                const channel = entryChannel(entry);
                const op = operationOf(entry);
                return (
                  <button
                    key={entry.seq}
                    type="button"
                    className={selected?.seq === entry.seq ? "event-row selected" : "event-row"}
                    onClick={() => select(entry.seq)}
                  >
                    <div className="event-row-top">
                      <span className="seq">#{entry.seq}</span>
                      <Badge color={channelColor(channel)}>{channel}</Badge>
                      {op ? (
                        <span className="op-dot" style={{ background: operationColor(op) }} title={op} />
                      ) : null}
                      <span className="event-time">{relativeTime(entry.receivedAt)}</span>
                    </div>
                    <span className="event-summary">{entrySummary(entry)}</span>
                  </button>
                );
              })
            )}
          </div>

          <div className="event-detail-pane">
            {selected ? (
              <EntryDetail entry={selected} />
            ) : (
              <div className="empty-state">
                <strong>Select an event</strong>
                <span>Pick a row to inspect its low-level headers, value, and offset.</span>
              </div>
            )}
          </div>
        </div>
      </section>
    </main>
  );
}
