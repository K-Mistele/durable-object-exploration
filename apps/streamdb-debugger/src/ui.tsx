import type { ReactNode } from "react";
import type { ChangeEvent } from "@durable-streams/state";
import { isChange, type ConnectionStatus, type StreamLogEntry } from "./stream";

/** Logical channel a log entry belongs to: a change-event type, or "control". */
export function entryChannel(entry: StreamLogEntry): string {
  if (isChange(entry)) return entry.event.type;
  const control = (entry.event as { headers?: { control?: string } }).headers?.control;
  return control ? `control:${control}` : "control";
}

export function channelColor(channel: string): string {
  if (channel.startsWith("control")) return "var(--quiet)";
  switch (channel) {
    case "branch":
      return "var(--accent-2)";
    case "commit":
      return "#9b8cff";
    case "file_version":
      return "var(--accent)";
    case "hydration_status":
      return "#ffcf6b";
    default:
      return "var(--muted)";
  }
}

export function operationColor(operation: string): string {
  switch (operation) {
    case "insert":
      return "var(--accent)";
    case "upsert":
      return "var(--accent-2)";
    case "update":
      return "#ffcf6b";
    case "delete":
      return "var(--danger)";
    default:
      return "var(--muted)";
  }
}

/** A one-line human summary of what an entry carries, for the high-level list. */
export function entrySummary(entry: StreamLogEntry): string {
  if (!isChange(entry)) {
    const control = (entry.event as { headers?: { control?: string } }).headers?.control;
    return control ? `control · ${control}` : "control event";
  }
  const event = entry.event as ChangeEvent;
  const value = event.value as Record<string, unknown> | undefined;
  if (!value) return event.key;
  switch (event.type) {
    case "commit":
      return `#${value.ordinal} ${String(value.message ?? "").split("\n")[0]}`;
    case "file_version":
      return `${value.change} · ${value.path}`;
    case "hydration_status":
      return `${value.status}${value.message ? ` · ${value.message}` : ""}`;
    case "branch":
      return `${value.ref} @ ${String(value.headCommit ?? "").slice(0, 7)} (head #${value.headOrdinal})`;
    default:
      return event.key;
  }
}

export function relativeTime(ts: number): string {
  const delta = Date.now() - ts;
  if (delta < 1000) return "just now";
  if (delta < 60_000) return `${Math.floor(delta / 1000)}s ago`;
  if (delta < 3_600_000) return `${Math.floor(delta / 60_000)}m ago`;
  return new Date(ts).toLocaleTimeString();
}

export function Badge({
  children,
  color,
  title,
}: {
  children: ReactNode;
  color?: string;
  title?: string;
}) {
  return (
    <span className="badge" style={color ? { color, borderColor: color } : undefined} title={title}>
      {children}
    </span>
  );
}

const STATUS_LABEL: Record<ConnectionStatus, string> = {
  connecting: "Connecting",
  live: "Live",
  error: "Error",
};

export function ConnectionBadge({ status }: { status: ConnectionStatus }) {
  return (
    <span className={`conn-badge conn-${status}`}>
      <span className="conn-dot" />
      {STATUS_LABEL[status]}
    </span>
  );
}
