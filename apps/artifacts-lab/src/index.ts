import {
  GIT_RANGE_DIFF_DB_PROTOCOL,
  gitRangeDiffStateSchema,
  makeBranchId,
  makeCommitId,
  makeFileVersionId,
  makeHydrationStatusId,
  type Branch,
  type Commit,
  type FileContent,
  type FileVersion,
} from "@durable-object-exploration/git-range-diff-db";

type ArtifactsPushedEvent = {
  type: "cf.artifacts.repo.pushed";
  source: { type: "artifacts.repo"; namespace: string; repoName: string };
  payload: {
    ref: string;
    before: string;
    after: string;
    totalCommitsCount: number;
    commitsTruncated: boolean;
    commits?: Array<{ id?: string; hash?: string; message?: string; timestamp?: string }>;
  };
  metadata: { eventTimestamp: string; eventSubscriptionId: string };
};

type ArtifactsLabEnv = Env & {
  CLOUDFLARE_ACCOUNT_ID?: string;
  CLOUDFLARE_API_TOKEN?: string;
  ARTIFACTS_PUSH_QUEUE_ID?: string;
  ARTIFACTS_NAMESPACE?: string;
  ELECTRIC_STREAM_ROOT?: string;
  ELECTRIC_STREAM_BEARER_TOKEN?: string;
  GIT_RANGE_DIFF_WORKSPACE?: string;
};

type ArtifactCommit = {
  hash: string;
  treeHash: string;
  parents: string[];
  message: string;
  authorName: string;
  authorEmail: string;
  committerName: string;
  committerEmail: string;
  authoredAt: number;
  committedAt: number;
};

type ArtifactTreeEntry = {
  path: string;
  type: "tree" | "blob" | "symlink" | "gitlink" | "exec";
  hash: string;
  mode?: string;
  size?: number;
};

type ChangedFile = {
  path: string;
  beforeEntry?: ArtifactTreeEntry;
  afterEntry?: ArtifactTreeEntry;
};

type ExistingBranchState = {
  branch?: Branch;
  fileVersions: FileVersion[];
  commitOrdinals: Map<string, number>;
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

async function artifactsApiJson<T>(env: ArtifactsLabEnv, namespace: string, repoName: string, path: string): Promise<T> {
  return cloudflareApi<T>(env, `/artifacts/namespaces/${namespace}/repos/${repoName}${path}`);
}

async function artifactsApiRaw(
  env: ArtifactsLabEnv,
  namespace: string,
  repoName: string,
  path: string,
): Promise<Response> {
  if (!env.CLOUDFLARE_ACCOUNT_ID) throw new Error("CLOUDFLARE_ACCOUNT_ID is not configured");
  if (!env.CLOUDFLARE_API_TOKEN) throw new Error("CLOUDFLARE_API_TOKEN is not configured");

  const response = await fetch(
    `https://api.cloudflare.com/client/v4/accounts/${env.CLOUDFLARE_ACCOUNT_ID}/artifacts/namespaces/${namespace}/repos/${repoName}${path}`,
    { headers: { Authorization: `Bearer ${env.CLOUDFLARE_API_TOKEN}` } },
  );
  if (!response.ok) throw new Error(`Artifacts API ${response.status}: ${await response.text()}`);
  return response;
}

function resultOf<T>(json: any): T {
  return (json?.result ?? json) as T;
}

function stringArray(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((item) => item != null).map((item) => String(item)) : [];
}

function requireString(value: unknown, field: string): string {
  if (typeof value !== "string") throw new Error(`Artifacts commit field ${field} must be a string`);
  return value;
}

function requireNumber(value: unknown, field: string): number {
  if (typeof value !== "number") throw new Error(`Artifacts commit field ${field} must be a number`);
  return value;
}

function normalizeCommit(raw: any, fallbackHash: string): ArtifactCommit {
  const commit = resultOf<any>(raw);
  const parents = Array.isArray(commit.parents) || Array.isArray(commit.parentHashes)
    ? stringArray(commit.parents ?? commit.parentHashes)
    : stringArray(commit.parentHash ? [commit.parentHash] : []);
  return {
    hash: requireString(commit.hash ?? commit.id ?? fallbackHash, "hash"),
    treeHash: requireString(commit.treeHash, "treeHash"),
    parents,
    message: requireString(commit.message, "message"),
    authorName: requireString(commit.author?.name, "author.name"),
    authorEmail: requireString(commit.author?.email, "author.email"),
    committerName: requireString(commit.committer?.name, "committer.name"),
    committerEmail: requireString(commit.committer?.email, "committer.email"),
    authoredAt: requireNumber(commit.authoredAt, "authoredAt"),
    committedAt: requireNumber(commit.committedAt, "committedAt"),
  };
}

async function readCommit(env: ArtifactsLabEnv, namespace: string, repoName: string, hash: string): Promise<ArtifactCommit> {
  const raw = await artifactsApiJson(env, namespace, repoName, `/commit/${hash}`);
  return normalizeCommit(raw, hash);
}

function normalizeTreeEntries(raw: any, prefix: string): ArtifactTreeEntry[] {
  const tree = resultOf<any>(raw);
  const entries = Array.isArray(tree) ? tree : tree.entries ?? tree.tree ?? [];
  return entries.map((entry: any) => {
    const name = entry.name ?? String(entry.path).split("/").filter(Boolean).at(-1);
    const path = prefix ? `${prefix}/${name}` : name;
    return {
      path,
      type: entry.type,
      hash: entry.hash ?? entry.oid,
      mode: entry.mode,
      size: entry.size,
    };
  });
}

async function readTreeEntries(
  env: ArtifactsLabEnv,
  namespace: string,
  repoName: string,
  treeHash: string,
  prefix = "",
): Promise<ArtifactTreeEntry[]> {
  const raw = await artifactsApiJson(env, namespace, repoName, `/tree/${treeHash}`);
  return normalizeTreeEntries(raw, prefix);
}

async function collectSubtreeFiles(
  env: ArtifactsLabEnv,
  namespace: string,
  repoName: string,
  treeHash: string,
  prefix = "",
): Promise<ArtifactTreeEntry[]> {
  const entries = await readTreeEntries(env, namespace, repoName, treeHash, prefix);
  const files = new Map<string, ArtifactTreeEntry>();
  for (const entry of entries) {
    if (entry.type === "tree") {
      const childFiles = await collectSubtreeFiles(env, namespace, repoName, entry.hash, entry.path);
      for (const file of childFiles) files.set(file.path, file);
    } else {
      files.set(entry.path, entry);
    }
  }
  return [...files.values()].sort((a, b) => a.path.localeCompare(b.path));
}

async function diffTrees(
  env: ArtifactsLabEnv,
  namespace: string,
  repoName: string,
  beforeTreeHash: string | undefined,
  afterTreeHash: string | undefined,
  prefix = "",
): Promise<ChangedFile[]> {
  if (beforeTreeHash && afterTreeHash && beforeTreeHash === afterTreeHash) return [];

  if (!beforeTreeHash && !afterTreeHash) return [];
  if (!beforeTreeHash && afterTreeHash) {
    return (await collectSubtreeFiles(env, namespace, repoName, afterTreeHash, prefix)).map((afterEntry) => ({
      path: afterEntry.path,
      afterEntry,
    }));
  }
  if (beforeTreeHash && !afterTreeHash) {
    return (await collectSubtreeFiles(env, namespace, repoName, beforeTreeHash, prefix)).map((beforeEntry) => ({
      path: beforeEntry.path,
      beforeEntry,
    }));
  }

  const beforeEntries = await readTreeEntries(env, namespace, repoName, beforeTreeHash!, prefix);
  const afterEntries = await readTreeEntries(env, namespace, repoName, afterTreeHash!, prefix);
  const beforeByPath = new Map(beforeEntries.map((entry) => [entry.path, entry]));
  const afterByPath = new Map(afterEntries.map((entry) => [entry.path, entry]));
  const changed: ChangedFile[] = [];

  for (const path of [...new Set([...beforeByPath.keys(), ...afterByPath.keys()])].sort()) {
    const beforeEntry = beforeByPath.get(path);
    const afterEntry = afterByPath.get(path);
    if (beforeEntry && afterEntry && beforeEntry.type === afterEntry.type && beforeEntry.hash === afterEntry.hash) {
      continue;
    }

    if (beforeEntry?.type === "tree" && afterEntry?.type === "tree") {
      changed.push(...await diffTrees(env, namespace, repoName, beforeEntry.hash, afterEntry.hash, beforeEntry.path));
      continue;
    }

    if (beforeEntry?.type === "tree") {
      changed.push(...(await collectSubtreeFiles(env, namespace, repoName, beforeEntry.hash, beforeEntry.path)).map((entry) => ({
        path: entry.path,
        beforeEntry: entry,
      })));
      if (afterEntry) changed.push({ path: afterEntry.path, afterEntry });
      continue;
    }

    if (afterEntry?.type === "tree") {
      changed.push(...(await collectSubtreeFiles(env, namespace, repoName, afterEntry.hash, afterEntry.path)).map((entry) => ({
        path: entry.path,
        afterEntry: entry,
      })));
      if (beforeEntry) changed.push({ path: beforeEntry.path, beforeEntry });
      continue;
    }

    changed.push({ path, beforeEntry, afterEntry });
  }

  return changed;
}

function isTextBytes(bytes: Uint8Array) {
  if (bytes.includes(0)) return false;
  try {
    new TextDecoder("utf-8", { fatal: true, ignoreBOM: false }).decode(bytes);
    return true;
  } catch {
    return false;
  }
}

function languageFromPath(path: string) {
  const ext = path.split(".").pop()?.toLowerCase();
  const map: Record<string, string> = {
    ts: "typescript",
    tsx: "tsx",
    js: "javascript",
    jsx: "jsx",
    json: "json",
    md: "markdown",
    css: "css",
    html: "html",
    yml: "yaml",
    yaml: "yaml",
  };
  return ext ? map[ext] : undefined;
}

async function readFileContent(
  env: ArtifactsLabEnv,
  namespace: string,
  repoName: string,
  commitHash: string,
  path: string,
  blobHash?: string,
): Promise<FileContent> {
  const response = await artifactsApiRaw(
    env,
    namespace,
    repoName,
    `/file?ref=${encodeURIComponent(commitHash)}&path=${encodeURIComponent(path)}`,
  );
  const bytes = new Uint8Array(await response.arrayBuffer());
  if (!isTextBytes(bytes)) {
    return {
      kind: "binary",
      byteLength: bytes.byteLength,
      artifactPointer: { namespace, repo: repoName, commit: commitHash, path, blobHash },
    };
  }
  return { kind: "text", text: new TextDecoder().decode(bytes) };
}

function slugPathPart(value: string) {
  return value.replace(/^refs\/heads\//, "").replace(/[^A-Za-z0-9._-]+/g, "-").replace(/^-+|-+$/g, "") || "ref";
}

function streamUrlFor(env: ArtifactsLabEnv, workspace: string, repoName: string, ref: string) {
  if (!env.ELECTRIC_STREAM_ROOT) throw new Error("ELECTRIC_STREAM_ROOT is not configured");
  const root = env.ELECTRIC_STREAM_ROOT.replace(/\/+$/, "");
  return `${root}/workspaces/${slugPathPart(workspace)}/repos/${slugPathPart(repoName)}/refs/${slugPathPart(ref)}`;
}

function streamHeaders(env: ArtifactsLabEnv) {
  if (!env.ELECTRIC_STREAM_BEARER_TOKEN) throw new Error("ELECTRIC_STREAM_BEARER_TOKEN is not configured");
  return { Authorization: `Bearer ${env.ELECTRIC_STREAM_BEARER_TOKEN}` };
}

async function ensureStateStream(env: ArtifactsLabEnv, streamUrl: string) {
  const response = await fetch(streamUrl, {
    method: "PUT",
    headers: { ...streamHeaders(env), "Content-Type": "application/json" },
  });
  if (!response.ok && response.status !== 409) {
    throw new Error(`Failed to create StreamDB stream ${response.status}: ${await response.text()}`);
  }
}

async function appendStateEvents(env: ArtifactsLabEnv, streamUrl: string, events: unknown[]) {
  if (events.length === 0) return;
  const response = await fetch(streamUrl, {
    method: "POST",
    headers: { ...streamHeaders(env), "Content-Type": "application/json" },
    body: JSON.stringify(events),
  });
  if (!response.ok) throw new Error(`Failed to append StreamDB events ${response.status}: ${await response.text()}`);
}

async function readExistingBranchState(env: ArtifactsLabEnv, streamUrl: string): Promise<ExistingBranchState> {
  const response = await fetch(streamUrl, { headers: streamHeaders(env) });
  if (response.status === 404) return { fileVersions: [], commitOrdinals: new Map() };
  if (!response.ok) throw new Error(`Failed to read StreamDB stream ${response.status}: ${await response.text()}`);

  const text = await response.text();
  if (!text.trim()) return { fileVersions: [], commitOrdinals: new Map() };
  let events: any[] = [];
  try {
    const parsed = JSON.parse(text);
    events = Array.isArray(parsed) ? parsed : [parsed];
  } catch {
    return { fileVersions: [], commitOrdinals: new Map() };
  }

  let branch: Branch | undefined;
  const fileVersions: FileVersion[] = [];
  const commitOrdinals = new Map<string, number>();
  for (const event of events) {
    if (event?.headers?.operation === "insert" || event?.headers?.operation === "upsert" || event?.headers?.operation === "update") {
      if (event.type === "branch") branch = event.value as Branch;
      if (event.type === "file_version") fileVersions.push(event.value as FileVersion);
      if (event.type === "commit") commitOrdinals.set(event.value.hash, event.value.ordinal);
    }
  }
  return { branch, fileVersions, commitOrdinals };
}

async function pathKey(path: string) {
  const bytes = new TextEncoder().encode(path);
  const digest = await crypto.subtle.digest("SHA-256", bytes);
  return Array.from(new Uint8Array(digest), (byte) => byte.toString(16).padStart(2, "0")).join("").slice(0, 24);
}

async function hydratePushToStream(env: ArtifactsLabEnv, event: ArtifactsPushedEvent) {
  const namespace = event.source.namespace ?? env.ARTIFACTS_NAMESPACE ?? "default";
  const repoName = event.source.repoName;
  const ref = event.payload.ref;
  const workspace = env.GIT_RANGE_DIFF_WORKSPACE ?? "durable-object-exploration";
  const streamUrl = streamUrlFor(env, workspace, repoName, ref);
  await ensureStateStream(env, streamUrl);

  const existing = await readExistingBranchState(env, streamUrl);
  const now = new Date().toISOString();
  await appendStateEvents(env, streamUrl, [
    gitRangeDiffStateSchema.hydrationStatus.upsert({
      value: {
        id: makeHydrationStatusId(repoName, ref, event.payload.after),
        workspace,
        repo: repoName,
        ref,
        commitHash: event.payload.after,
        status: "processing",
        updatedAt: now,
      },
    }),
  ]);

  try {
    const eventCommitHashes = event.payload.commits
      ?.map((commit) => commit.hash ?? commit.id)
      .filter((hash): hash is string => Boolean(hash))
      .reverse();
    const commitHashes = eventCommitHashes?.length ? eventCommitHashes : [event.payload.after];
    let nextOrdinal = existing.branch?.headOrdinal ?? Math.max(0, ...existing.commitOrdinals.values());
    const baseCommit = existing.branch?.baseCommit ?? event.payload.before;
    const baseOrdinal = existing.branch?.baseOrdinal ?? 0;
    const initializedPathKeys = new Set(existing.fileVersions.map((version) => version.path));
    const events: unknown[] = [];

    for (const commitHash of commitHashes) {
      if (existing.commitOrdinals.has(commitHash)) continue;
      const commit = await readCommit(env, namespace, repoName, commitHash);
      const parentHash = commit.parents[0] ?? event.payload.before;
      const parentCommit = parentHash ? await readCommit(env, namespace, repoName, parentHash) : undefined;
      const changedFiles = await diffTrees(env, namespace, repoName, parentCommit?.treeHash, commit.treeHash);
      const ordinal = ++nextOrdinal;

      const commitValue: Commit = {
        id: makeCommitId(commit.hash),
        workspace,
        repo: repoName,
        ref,
        hash: commit.hash,
        parents: commit.parents,
        ordinal,
        message: commit.message,
        authorName: commit.authorName,
        authorEmail: commit.authorEmail,
        committerName: commit.committerName,
        committerEmail: commit.committerEmail,
        authoredAt: commit.authoredAt,
        committedAt: commit.committedAt,
      };
      events.push(gitRangeDiffStateSchema.commits.insert({ value: commitValue }));

      for (const { path: changedPath, beforeEntry, afterEntry } of changedFiles) {
        const key = await pathKey(changedPath);
        if (!initializedPathKeys.has(changedPath) && beforeEntry) {
          events.push(gitRangeDiffStateSchema.fileVersions.insert({
            value: {
              id: makeFileVersionId(baseCommit, key),
              workspace,
              repo: repoName,
              ref,
              commitHash: baseCommit,
              ordinal: baseOrdinal,
              path: changedPath,
              change: "base",
              content: await readFileContent(env, namespace, repoName, baseCommit, changedPath, beforeEntry.hash),
              mode: beforeEntry.mode,
              language: languageFromPath(changedPath),
            },
          }));
        }
        initializedPathKeys.add(changedPath);

        const content = afterEntry
          ? await readFileContent(env, namespace, repoName, commit.hash, changedPath, afterEntry.hash)
          : null;
        events.push(gitRangeDiffStateSchema.fileVersions.insert({
          value: {
            id: makeFileVersionId(commit.hash, key),
            workspace,
            repo: repoName,
            ref,
            commitHash: commit.hash,
            ordinal,
            path: changedPath,
            change: beforeEntry && afterEntry ? "modified" : afterEntry ? "added" : "deleted",
            content,
            mode: afterEntry?.mode ?? beforeEntry?.mode,
            language: languageFromPath(changedPath),
          },
        }));
      }
    }

    const branchValue: Branch = {
      id: makeBranchId(workspace, repoName, ref),
      protocol: GIT_RANGE_DIFF_DB_PROTOCOL,
      workspace,
      repo: repoName,
      ref,
      baseCommit,
      baseOrdinal,
      headCommit: event.payload.after,
      headOrdinal: nextOrdinal,
      updatedAt: new Date().toISOString(),
    };
    events.push(gitRangeDiffStateSchema.branch.upsert({ value: branchValue }));
    events.push(gitRangeDiffStateSchema.hydrationStatus.upsert({
      value: {
        id: makeHydrationStatusId(repoName, ref, event.payload.after),
        workspace,
        repo: repoName,
        ref,
        commitHash: event.payload.after,
        status: "ready",
        updatedAt: new Date().toISOString(),
      },
    }));
    await appendStateEvents(env, streamUrl, events);
    console.log("hydrated git range diff stream", JSON.stringify({ streamUrl, repoName, ref, eventCount: events.length }));
  } catch (error) {
    await appendStateEvents(env, streamUrl, [
      gitRangeDiffStateSchema.hydrationStatus.upsert({
        value: {
          id: makeHydrationStatusId(repoName, ref, event.payload.after),
          workspace,
          repo: repoName,
          ref,
          commitHash: event.payload.after,
          status: "error",
          message: error instanceof Error ? error.message : String(error),
          updatedAt: new Date().toISOString(),
        },
      }),
    ]);
    throw error;
  }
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

  async queue(batch, env) {
    for (const message of batch.messages) {
        const event = message.body as ArtifactsPushedEvent

        // we only want to process the repo push event
        if (event.type !== 'cf.artifacts.repo.pushed') continue;

        console.log('artifact pushed:', JSON.stringify(message))
        await hydratePushToStream(env as ArtifactsLabEnv, event);

    }
  }
} satisfies ExportedHandler<Env>;
