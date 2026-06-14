type ArtifactsPushedEvent = {
  type: "cf.artifacts.repo.pushed";
  source: { type: "artifacts.repo"; namespace: string; repoName: string };
  payload: {
    ref: string;
    before: string;
    after: string;
    totalCommitsCount: number;
    commitsTruncated: boolean;
  };
  metadata: { eventTimestamp: string; eventSubscriptionId: string };
};

type ArtifactsLabEnv = Env & {
  CLOUDFLARE_ACCOUNT_ID?: string;
  CLOUDFLARE_API_TOKEN?: string;
  ARTIFACTS_PUSH_QUEUE_ID?: string;
  ARTIFACTS_NAMESPACE?: string;
};

type SubscriptionEnsureResult =
  | { ok: true; id: string; created: boolean; sourceShape: "repo_name" | "repoName" }
  | { ok: false; reason: string };

async function cloudflareApi<T>(env: ArtifactsLabEnv, path: string, init?: RequestInit): Promise<T> {
  if (!env.CLOUDFLARE_ACCOUNT_ID) throw new Error("CLOUDFLARE_ACCOUNT_ID is not configured");
  if (!env.CLOUDFLARE_API_TOKEN) throw new Error("CLOUDFLARE_API_TOKEN is not configured");

  const response = await fetch(
    `https://api.cloudflare.com/client/v4/accounts/${env.CLOUDFLARE_ACCOUNT_ID}${path}`,
    {
      ...init,
      headers: {
        Authorization: `Bearer ${env.CLOUDFLARE_API_TOKEN}`,
        "Content-Type": "application/json",
        ...init?.headers,
      },
    },
  );
  const text = await response.text();
  const json = text ? JSON.parse(text) : null;
  if (!response.ok || json?.success === false) {
    throw new Error(`Cloudflare API ${response.status}: ${text}`);
  }
  return json as T;
}

async function ensureRepoPushSubscription(env: ArtifactsLabEnv, repoName: string): Promise<SubscriptionEnsureResult> {
  const queueId = env.ARTIFACTS_PUSH_QUEUE_ID;
  const namespace = env.ARTIFACTS_NAMESPACE ?? "default";
  if (!queueId) return { ok: false, reason: "ARTIFACTS_PUSH_QUEUE_ID is not configured" };
  if (!env.CLOUDFLARE_ACCOUNT_ID || !env.CLOUDFLARE_API_TOKEN) {
    return { ok: false, reason: "Cloudflare API credentials are not configured" };
  }

  const subscriptions = await cloudflareApi<{ result: Array<any> }>(
    env,
    `/event_subscriptions/subscriptions?queue_id=${queueId}&per_page=100`,
  );
  const existing = subscriptions.result.find((sub) => {
    const sourceRepo = sub.source?.repo_name ?? sub.source?.repoName;
    return sub.destination?.queue_id === queueId
      && sub.source?.type === "artifacts.repo"
      && sub.source?.namespace === namespace
      && sourceRepo === repoName
      && Array.isArray(sub.events)
      && sub.events.includes("pushed");
  });

  const name = `${namespace}-${repoName}-pushes`;
  const bodyFor = (sourceShape: "repo_name" | "repoName") => ({
    name,
    enabled: true,
    source: sourceShape === "repo_name"
      ? { type: "artifacts.repo", namespace, repo_name: repoName }
      : { type: "artifacts.repo", namespace, repoName },
    destination: { type: "queues.queue", queue_id: queueId },
    events: ["pushed"],
  });

  if (existing) {
    await cloudflareApi(env, `/event_subscriptions/subscriptions/${existing.id}`, {
      method: "PATCH",
      body: JSON.stringify(bodyFor("repo_name")),
    });
    return { ok: true, id: existing.id, created: false, sourceShape: "repo_name" };
  }

  try {
    const created = await cloudflareApi<{ result: { id: string } }>(env, "/event_subscriptions/subscriptions", {
      method: "POST",
      body: JSON.stringify(bodyFor("repo_name")),
    });
    return { ok: true, id: created.result.id, created: true, sourceShape: "repo_name" };
  } catch (repoNameError) {
    const created = await cloudflareApi<{ result: { id: string } }>(env, "/event_subscriptions/subscriptions", {
      method: "POST",
      body: JSON.stringify(bodyFor("repoName")),
    });
    return { ok: true, id: created.result.id, created: true, sourceShape: "repoName" };
  }
}

export default {
  async fetch(request: Request, env: ArtifactsLabEnv): Promise<Response> {
    const requestUrl = new URL(request.url);
    const path = requestUrl.pathname;

    // ── Provision a fresh repo. create() returns a one-time plaintext token. ──
    if (path === "/provision") {
      const name = requestUrl.searchParams.get("name") ?? "agent-demo";
      const created = await env.ARTIFACTS.create(name, {
        description: "artifacts-lab demo repo",
        setDefaultBranch: "main",
      });
      const subscription = await ensureRepoPushSubscription(env, name);
      return Response.json({
        name: created.name,
        remote: created.remote,
        subscription,
      });
    }

    // ── Prove a push landed — binding only, no content API needed. ──
    if (path === "/info") {
      const name = requestUrl.searchParams.get("name") 
      if (!name) return new Response('Not Found', {status: 404})
        
      const repo = await env.ARTIFACTS.get(name);
      const info = await (repo as any).info();
      return Response.json({
        name: info.name,
        defaultBranch: info.defaultBranch,
        lastPushAt: info.lastPushAt,
        updatedAt: info.updatedAt,
        readOnly: info.readOnly,
        remote: info.remote,
      });
    }

    // ── List repos in the namespace. ──
    if (path === "/repos") {
      const list = await env.ARTIFACTS.list({ limit: 50 });
      return Response.json(list);
    }

    // ── Import an EXISTING git repo by URL ──
    // import()'s source is { url, branch?, depth? } — there is NO auth field.
    //   • Public source URL  → works.
    //   • Private source     → only chance is a token embedded in the URL, e.g.
    //         https://x-access-token:<GITHUB_PAT>@github.com/owner/repo.git
    //     Undocumented; the service may reject it with code REMOTE_AUTH_REQUIRED.
    //   • Reliable private path = clone the repo yourself, then `git push` it in.
    if (path === "/import") {
      const src = requestUrl.searchParams.get("url");
      const name = requestUrl.searchParams.get("name") ?? "imported-repo";
      if (!src) {
        return new Response("usage: /import?url=<https git url>&name=<repo>\n", { status: 400 });
      }
      try {
        const result = await env.ARTIFACTS.import({
          source: { url: src },
          target: { name, opts: { description: `imported from ${src}` } },
        });
        return Response.json({ ok: true, name: result.name, remote: result.remote });
      } catch (err) {
        // A private source surfaces here — look for code "REMOTE_AUTH_REQUIRED".
        const code = (err as Partial<ArtifactsError>)?.code ?? null;
        return Response.json({ ok: false, code, error: String(err) }, { status: 502 });
      }
    }

    return new Response(
      [
        "artifacts-lab",
        "  GET /provision?name=…      create a repo and ensure push subscription",
        "  GET /info?name=…           repo metadata (lastPushAt proves a push)",
        "  GET /repos                 list repos in the namespace",
        "  GET /import?url=…&name=…   import an existing git repo by URL",
        "",
      ].join("\n"),
      { headers: { "content-type": "text/plain" } },
    );
  },

  async queue(batch, env, ctx) {
    for (const message of batch.messages) {
        const event = message.body as ArtifactsPushedEvent

        // we only want to process the repo push event
        if (event.type !== 'cf.artifacts.repo.pushed') continue;

        console.log('artifact pushed:', JSON.stringify(message))

    }
  }
} satisfies ExportedHandler<Env>;
