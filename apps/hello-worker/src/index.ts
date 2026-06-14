import { DurableObject } from "cloudflare:workers";

// ── The Durable Object: one instance per ID, single-threaded, own SQLite DB ──
export class Counter extends DurableObject<Env> {

	
  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    // Schema setup ONLY — blockConcurrencyWhile gates requests until it's ready.
    ctx.blockConcurrencyWhile(async () => {
      this.ctx.storage.sql.exec(
        `CREATE TABLE IF NOT EXISTS counter (id INTEGER PRIMARY KEY, value INTEGER NOT NULL)`
      );
      this.ctx.storage.sql.exec(`INSERT OR IGNORE INTO counter (id, value) VALUES (1, 0)`);
    });
  }

  // An RPC method. exec() is synchronous; .one() returns the single row.
  async increment(): Promise<number> {
    const row = this.ctx.storage.sql
      .exec<{ value: number }>(`UPDATE counter SET value = value + 1 WHERE id = 1 RETURNING value`)
      .one();
    return row.value;
  }
}


let naive = 0;

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const path = new URL(request.url).pathname;

    if (path === "/naive") {
      naive += 1;
      return Response.json({ counter: "naive (module global)", value: naive });
    }

    if (path === "/count") {
      const stub = env.COUNTER.getByName("global");  // same name ⇒ same DO, worldwide
      const value = await stub.increment();        // RPC — reads like a local call
      return Response.json({ counter: "durable object", value });
    }

    return new Response("GET /count (durable) or /naive (lies)\n");
  },
} satisfies ExportedHandler<Env>;