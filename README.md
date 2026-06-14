# Durable Object Exploration

Bun workspace monorepo for experimenting with Durable Object-inspired patterns using Node as the runtime and `tsup` for TypeScript builds.

## Commands

```sh
bun install
bun run dev
bun run build
bun run check
```

Root scripts fan out to workspaces with Bun filters. `dev` runs matching workspace scripts in parallel, while `build` and `check` run across every workspace.

## Layout

- `packages/durable-object-core` - reusable TypeScript library built with `tsup`
- `apps/playground` - Node playground app that consumes the core package through the workspace dependency
