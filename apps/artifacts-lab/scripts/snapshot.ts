#!/usr/bin/env bun
/**
 * snapshot — seed a Cloudflare Artifacts repo from a git branch, ENTIRELY IN MEMORY.
 *
 * No on-disk clone: isomorphic-git over an in-memory memfs volume. This is the same
 * shape as @cloudflare/shell's Workspace (git over a virtual FS), and a working model
 * of the capstone "producer" that pushes edits into Artifacts.
 *
 * Flow:
 *   1. ask the artifacts-lab Worker to get-or-create the repo + mint a write token (/ensure)
 *   2. shallow-clone the source branch's objects into memory (depth 1, no checkout)
 *   3. (default) collapse to a single orphan commit reusing that tree — history-less
 *   4. push it to the Artifacts repo's `main`
 *
 * Source auth uses YOUR existing git credentials (the system credential helper),
 * so nothing is hardcoded. Run:  bun run snapshot -- --help
 */
import { Command } from "commander";
import { spawn } from "node:child_process";
import git from "isomorphic-git";
import http from "isomorphic-git/http/node";
import { Volume, createFsFromVolume } from "memfs";

const DEFAULT_WORKER = "https://artifacts-lab.humanlayer.workers.dev";
const DEFAULT_SOURCE = "https://github.com/HumanLayer/synclayer";

interface EnsureResult {
  name: string;
  remote: string;
  created: boolean;
  token: string;
  expiresAt: string;
}

/** Bridge to the user's EXISTING git setup: ask the configured credential helper. */
function gitCredentialAuth(url: string): Promise<{ username: string; password: string }> {
  const { protocol, host } = new URL(url);
  return new Promise((resolve, reject) => {
    const proc = spawn("git", ["credential", "fill"]);
    let out = "";
    proc.stdout.on("data", (d: Buffer) => (out += d.toString()));
    proc.on("error", reject);
    proc.on("close", () => {
      const kv: Record<string, string> = {};
      for (const line of out.split("\n")) {
        const i = line.indexOf("=");
        if (i > 0) kv[line.slice(0, i)] = line.slice(i + 1);
      }
      if (!kv.password) {
        reject(new Error(`no stored credential for ${host} — is a git credential helper configured? (try: git credential fill)`));
        return;
      }
      resolve({ username: kv.username || "x-access-token", password: kv.password });
    });
    proc.stdin.end(`protocol=${protocol.replace(":", "")}\nhost=${host}\n\n`);
  });
}

async function ensureRepo(workerBase: string, name: string): Promise<EnsureResult> {
  const res = await fetch(`${workerBase.replace(/\/+$/, "")}/ensure?name=${encodeURIComponent(name)}`);
  if (!res.ok) throw new Error(`/ensure failed: HTTP ${res.status} — ${await res.text()}`);
  return (await res.json()) as EnsureResult;
}

function deriveRepoName(source: string): string {
  const seg = source.replace(/\/+$/, "").split("/").pop() ?? "snapshot";
  return seg.replace(/\.git$/, "");
}

const log = (msg: string) => process.stderr.write(`${msg}\n`);

const program = new Command();
program
  .name("snapshot")
  .description("Snapshot a git branch into a Cloudflare Artifacts repo — entirely in memory, no disk clone.")
  .option("-s, --source <url>", "source git repo (HTTPS)", DEFAULT_SOURCE)
  .option("-r, --repo <name>", "target Artifacts repo name (default: derived from --source)")
  .option("-b, --branch <ref>", "source branch to snapshot", "main")
  .option("-w, --worker <url>", "artifacts-lab Worker base URL", DEFAULT_WORKER)
  .option("-m, --message <msg>", "snapshot commit message")
  .option("--full", "push full history instead of a single squashed snapshot", false)
  .action(async (opts) => {
    try {
      const repoName: string = opts.repo ?? deriveRepoName(opts.source);
      const message: string = opts.message ?? `Snapshot of ${repoName}@${opts.branch}`;

      // 1) Control plane: ensure the Artifacts repo exists, get a fresh write token.
      log(`→ ensuring Artifacts repo "${repoName}" via ${opts.worker} …`);
      const target = await ensureRepo(opts.worker, repoName);
      log(`  ${target.created ? "created" : "exists"} · ${target.remote}`);
      const tokenSecret = target.token.split("?")[0]; // strip ?expires= for Basic auth

      // 2) Shallow, single-branch, NO checkout — fetch just the objects into memory.
      const fs = createFsFromVolume(new Volume());
      const dir = "/repo";
      log(`→ cloning ${opts.source} @ ${opts.branch} (in memory${opts.full ? ", full history" : ", depth 1"}) …`);
      await git.clone({
        fs,
        http,
        dir,
        url: opts.source,
        ref: opts.branch,
        singleBranch: true,
        depth: opts.full ? undefined : 1,
        noCheckout: true, // we only need the object store, never the working tree
        onAuth: gitCredentialAuth,
      });

      // 3) Choose the ref to push.
      let localRef: string;
      if (opts.full) {
        localRef = opts.branch; // push the cloned branch as-is
      } else {
        const headOid = await git.resolveRef({ fs, dir, ref: "HEAD" });
        const { commit } = await git.readCommit({ fs, dir, oid: headOid });
        const who = {
          name: "artifacts-lab snapshot",
          email: "snapshot@artifacts-lab",
          timestamp: Math.floor(Date.now() / 1000),
          timezoneOffset: 0,
        };
        const orphan = await git.writeCommit({
          fs,
          dir,
          commit: { message: `${message}\n`, tree: commit.tree, parent: [], author: who, committer: who },
        });
        localRef = "refs/heads/__snapshot";
        await git.writeRef({ fs, dir, ref: localRef, value: orphan, force: true });
        log(`  snapshot commit ${orphan.slice(0, 10)} (tree ${commit.tree.slice(0, 10)}, no history)`);
      }

      // 4) Push into Artifacts as `main`. force: histories are unrelated.
      log(`→ pushing → ${target.remote} (main) …`);
      const result = await git.push({
        fs,
        http,
        dir,
        url: target.remote,
        ref: localRef,
        remoteRef: "main",
        force: true,
        onAuth: () => ({ username: "x", password: tokenSecret }),
      });

      process.stdout.write(JSON.stringify({ repo: target.name, remote: target.remote, push: result }, null, 2) + "\n");
      if (result?.error) {
        log(`✗ push reported: ${result.error}`);
        process.exitCode = 1;
      } else {
        // NB: the repo's lastPushAt lags in this beta, so /info won't reflect the push
        // promptly. The "refs" above are the real confirmation; `git ls-remote` double-checks.
        log(`✓ pushed — the "refs" above confirm it (lastPushAt lags in beta; trust the refs).`);
      }
    } catch (err) {
      log(`✗ ${err instanceof Error ? err.message : String(err)}`);
      process.exitCode = 1;
    }
  });

program.parseAsync();
