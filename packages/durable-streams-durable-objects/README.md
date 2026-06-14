# durable-streams-durable-object

A [Durable Streams](https://durablestreams.com) protocol server on Cloudflare
Workers, where **each stream URL is owned by exactly one SQLite-backed Durable
Object**. Passes the full default `@durable-streams/server-conformance-tests`
suite for `/v1/stream/*` (326/326 runnable tests; the 6 opt-in `__ds`
subscription tests are skipped — see below).

## Architecture

```
Worker (src/index.ts default export)
  └─ routes /v1/stream/{path}  →  env.STREAMS.getByName(pathname)
                                    └─ DurableStreamObject  (one DO per stream)
```

- **One DO per stream.** The DO instance is keyed by the stream's URL pathname,
  so every request for a given stream lands on the same single-threaded object.
- **SQLite storage** (`src/store.ts`): a single-row `meta` table, one `messages`
  row per append (the post-processing bytes, with the row's `offset` being the
  offset *after* the message), and a `producers` table for idempotency state.
- **Atomic appends without locks.** The runtime serializes requests to a DO and
  coalesces SQL writes between `await`s, so the validate→append→commit path is
  atomic. (The Node reference server needs explicit per-producer locks; the DO
  model removes that need.)
- **Live readers in memory.** Long-poll waiters and the SSE loop are held in the
  DO while the request pins it; appends notify them after the write commits.
- **Copy-on-fork.** A fork PUT calls the source DO over RPC (`exportFork`) to
  copy the inherited prefix and take a reference; reads then stay entirely local.
  Deleting a fork releases the reference (`releaseFork`), cascading GC of a
  soft-deleted source once its last fork is gone.
- **TTL/expiry** is enforced lazily on access and actively via a DO alarm.

Protocol helpers (offsets, content-type, JSON flatten, producers, cursors, SSE
framing, headers) live under `src/protocol/` and are faithful ports of the
reference server's pure functions.

## Commands

Run from the repo root or this package directory.

```sh
# Start the local server (workerd via wrangler) on http://localhost:8787
bun run --filter durable-streams-durable-object dev

# Type-check
bun run --filter durable-streams-durable-object check

# Regenerate worker-configuration.d.ts after editing wrangler.jsonc
bun run --filter durable-streams-durable-object cf-typegen

# Run the conformance suite against a running dev server
bun run --filter durable-streams-durable-object conformance
# (override the target: CONFORMANCE_TEST_URL=http://localhost:8787)
```

`conformance` runs `scripts/conformance.sh`, which invokes the vitest bundled
with the conformance package against `conformance/run.test.ts`. (The published
`durable-streams-server-conformance` CLI is bypassed because its vitest
discovery doesn't match bun's `.bun/` install layout.)

## Conformance status

`bun run conformance` → **326 passed, 6 skipped, 0 failed**.

The 6 skipped tests are the reserved `__ds` subscription APIs (webhook / pull-wake
delivery with Ed25519 signing, JWKS, and lease fencing). They only run when the
suite is invoked with `{ subscriptions: true }`, which the default CLI run does
not do — they are an additive protocol extension, not part of core `/v1/stream/*`
streaming. They are not implemented here.
