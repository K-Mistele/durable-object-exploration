# streamdb-debugger

A small [TanStack Router](https://tanstack.com/router) + React app that connects to a
**Durable Streams StreamDB** stream with a bearer token and acts as a live debugger for the
`git-range-diff-db` protocol produced by `apps/artifacts-lab`.

## What it shows

Two routes, sharing a single live stream connection:

- **`/` — Event Inspector** (the debugger): a high-level, filterable timeline of every item
  observed flowing through the StreamDB consumer — both change events (`branch`, `commit`,
  `file_version`, `hydration_status`) and stream control events. Click any row to drill into the
  low-level detail: decoded headers (`operation`, `txid`, server timestamp), batch + offset
  metadata, `value` / `old_value`, and the raw event JSON. The selected event is reflected in the
  URL (`?seq=`) so detail views are shareable.
- **`/diff` — Files & Diff**: the materialized state rendered with
  [`@pierre/trees`](https://trees.software) (changed-file tree) and
  [`@pierre/diffs`](https://diffs.com) (syntax-highlighted split diff), plus a commit-range picker
  that resolves which files changed between any two ordinals.

## Configuration

Create `apps/streamdb-debugger/.env` (gitignored). The bearer token and stream root mirror
`apps/artifacts-lab/.dev.vars`:

```sh
VITE_ELECTRIC_STREAM_ROOT=https://api.electric-sql.cloud/v1/stream/svc-wicked-coral-okz5g89r4f
VITE_STREAM_ID=workspaces/durable-object-exploration/repos/synclayer/refs/main
VITE_ELECTRIC_STREAM_BEARER_TOKEN=<token from apps/artifacts-lab/.dev.vars>
```

All three have sensible defaults in `src/stream.ts`; only the bearer token is required for a
private stream.

## Run

```sh
bun install
bun run --filter streamdb-debugger dev   # http://localhost:5173
bun run --filter streamdb-debugger build # type-check + production bundle
```

## How the live layer works

`src/stream.ts` creates the StreamDB instance and observes every consumed batch via `onBatch`,
recording each item with a sequence number, batch index, and offset into an immutable store
(`getStore` returns a fresh reference on every change, so `useSyncExternalStore` re-renders on new
events). `src/hooks.ts` exposes `useStreamStore()`. The Files & Diff page reads the materialized
TanStack DB collections directly via `useLiveQuery`.
