import { useEffect, useMemo, useState } from "react";
import { useLiveQuery } from "@tanstack/react-db";
import { MultiFileDiff } from "@pierre/diffs/react";
import type { FileContents } from "@pierre/diffs";
import { FileTree, useFileTree, useFileTreeSelection } from "@pierre/trees/react";
import type { GitStatus } from "@pierre/trees";
import type { FileVersion } from "@durable-object-exploration/git-range-diff-db";
import { useStreamStore } from "../hooks";
import { db, streamId, streamUrl } from "../stream";

type FileStatus = "added" | "modified" | "deleted" | "renamed";

type ChangedFile = {
  path: string;
  status: FileStatus;
  oldVersion?: FileVersion;
  newVersion?: FileVersion;
};

function resolveVersion(versions: FileVersion[], path: string, ordinal: number) {
  return versions
    .filter((version) => version.path === path && version.ordinal <= ordinal)
    .sort((a, b) => b.ordinal - a.ordinal)[0];
}

function deriveStatus(
  oldVersion: FileVersion | undefined,
  newVersion: FileVersion | undefined,
  rangeVersions: FileVersion[],
): FileStatus {
  if (rangeVersions.some((version) => version.change === "renamed")) return "renamed";
  if (!oldVersion?.content && newVersion?.content) return "added";
  if (oldVersion?.content && !newVersion?.content) return "deleted";
  return "modified";
}

function textFromVersion(version: FileVersion | undefined) {
  if (!version?.content) return "";
  if (version.content.kind !== "text") return undefined;
  return version.content.text;
}

function ChangedFileTree({
  files,
  selectedPath,
  onSelect,
}: {
  files: ChangedFile[];
  selectedPath?: string;
  onSelect: (path: string) => void;
}) {
  const paths = useMemo(() => files.map((file) => file.path).sort(), [files]);
  const gitStatus = useMemo(
    () => files.map((file) => ({ path: file.path, status: file.status as GitStatus })),
    [files],
  );
  return (
    <TreeModel
      key={paths.join("\n")}
      paths={paths}
      gitStatus={gitStatus}
      selectedPath={selectedPath}
      onSelect={onSelect}
    />
  );
}

function TreeModel({
  paths,
  gitStatus,
  selectedPath,
  onSelect,
}: {
  paths: string[];
  gitStatus: Array<{ path: string; status: GitStatus }>;
  selectedPath?: string;
  onSelect: (path: string) => void;
}) {
  const { model } = useFileTree({
    paths,
    gitStatus,
    search: true,
    fileTreeSearchMode: "hide-non-matches",
    initialExpandedPaths: [".", "src", "apps", "packages"],
    icons: { set: "standard", colored: true },
  });
  const selectedPaths = useFileTreeSelection(model);

  useEffect(() => {
    const next = selectedPaths[0];
    if (next && next !== selectedPath) onSelect(next);
  }, [onSelect, selectedPath, selectedPaths]);

  useEffect(() => {
    if (!selectedPath && paths[0]) onSelect(paths[0]);
  }, [onSelect, paths, selectedPath]);

  return <FileTree model={model} className="file-tree" />;
}

function DiffPane({ file }: { file?: ChangedFile }) {
  const oldText = textFromVersion(file?.oldVersion);
  const newText = textFromVersion(file?.newVersion);

  const oldFile = useMemo<FileContents | undefined>(() => {
    if (!file || oldText === undefined) return undefined;
    return {
      name: file.oldVersion?.previousPath ?? file.path,
      contents: oldText,
      cacheKey: `${file.oldVersion?.commitHash ?? "empty"}:${file.path}:old`,
    };
  }, [file, oldText]);

  const newFile = useMemo<FileContents | undefined>(() => {
    if (!file || newText === undefined) return undefined;
    return {
      name: file.path,
      contents: newText,
      cacheKey: `${file.newVersion?.commitHash ?? "empty"}:${file.path}:new`,
    };
  }, [file, newText]);

  if (!file) {
    return <div className="empty-state">Select a changed file to render a Pierre diff.</div>;
  }

  if (!oldFile || !newFile) {
    return (
      <div className="empty-state">
        <strong>{file.path}</strong>
        <span>Binary or omitted content. The stream has change metadata, but no inline text diff.</span>
      </div>
    );
  }

  return (
    <MultiFileDiff
      oldFile={oldFile}
      newFile={newFile}
      options={{
        theme: { dark: "pierre-dark", light: "pierre-light" },
        themeType: "dark",
        diffStyle: "split",
        overflow: "scroll",
        hunkSeparators: "line-info-basic",
      }}
    />
  );
}

export function DiffPage() {
  const store = useStreamStore();
  const [fromOrdinal, setFromOrdinal] = useState<number | undefined>();
  // "latest" follows the stream head live; a number pins to a specific commit.
  const [toMode, setToMode] = useState<"latest" | number>("latest");
  const [selectedPath, setSelectedPath] = useState<string | undefined>();

  const { data: branches = [] } = useLiveQuery((q) => q.from({ branch: db.collections.branch }));
  const { data: commits = [] } = useLiveQuery((q) =>
    q.from({ commit: db.collections.commits }).orderBy(({ commit }) => commit.ordinal, "asc"),
  );
  const { data: fileVersions = [] } = useLiveQuery((q) => q.from({ version: db.collections.fileVersions }));

  const branch = branches[0];

  // Newest ordinal on the stream — recomputed live as commits arrive. Takes the
  // max of the branch head and the commit collection so it stays correct even if
  // a commit lands before its branch upsert.
  const latestOrdinal = useMemo(
    () => Math.max(branch?.headOrdinal ?? 0, 0, ...commits.map((commit) => commit.ordinal)),
    [branch?.headOrdinal, commits],
  );
  const latestCommit = commits.find((commit) => commit.ordinal === latestOrdinal);

  const range = useMemo(() => {
    const base = branch?.baseOrdinal ?? 0;
    const to = toMode === "latest" ? latestOrdinal : toMode;
    return { from: fromOrdinal ?? base, to };
  }, [branch?.baseOrdinal, fromOrdinal, toMode, latestOrdinal]);

  const changedFiles = useMemo<ChangedFile[]>(() => {
    const grouped = new Map<string, FileVersion[]>();
    for (const version of fileVersions) {
      if (version.ordinal <= range.from || version.ordinal > range.to || version.change === "base") continue;
      const group = grouped.get(version.path) ?? [];
      group.push(version);
      grouped.set(version.path, group);
    }

    return [...grouped.entries()]
      .map(([path, rangeVersions]) => {
        const oldVersion = resolveVersion(fileVersions, path, range.from);
        const newVersion = resolveVersion(fileVersions, path, range.to);
        return { path, oldVersion, newVersion, status: deriveStatus(oldVersion, newVersion, rangeVersions) };
      })
      .sort((a, b) => a.path.localeCompare(b.path));
  }, [fileVersions, range.from, range.to]);

  const selectedFile = changedFiles.find((file) => file.path === selectedPath) ?? changedFiles[0];

  useEffect(() => {
    if (!selectedPath && changedFiles[0]) setSelectedPath(changedFiles[0].path);
  }, [changedFiles, selectedPath]);

  return (
    <main className="page diff-page">
      <section className="hero-card">
        <div>
          <p className="eyebrow">Files &amp; Diff</p>
          <h2>
            {branch?.repo ?? "synclayer"} · {branch?.ref ?? "refs/heads/main"}
          </h2>
          <p className="stream-url">{streamId}</p>
        </div>
        <div className="stat-strip">
          <span>
            <strong>{commits.length}</strong> commits
          </span>
          <span>
            <strong>{fileVersions.length}</strong> versions
          </span>
          <span>
            <strong>{changedFiles.length}</strong> changed in range
          </span>
          <span>
            <strong>{store.status}</strong> stream
          </span>
        </div>
      </section>

      {store.error ? <section className="error-card">StreamDB error: {store.error}</section> : null}

      <section className="panel range-panel">
        <div className="panel-head">
          <div>
            <h2>Commit Range</h2>
            <p>Pick ordinals to query which files changed and resolve full file versions.</p>
          </div>
          <button
            type="button"
            onClick={() => {
              setFromOrdinal(undefined);
              setToMode("latest");
            }}
          >
            Reset to branch
          </button>
        </div>
        <div className="range-controls">
          <label>
            From
            <select value={range.from} onChange={(event) => setFromOrdinal(Number(event.target.value))}>
              <option value={branch?.baseOrdinal ?? 0}>
                base ({branch?.baseCommit?.slice(0, 7) ?? "unknown"})
              </option>
              {commits.map((commit) => (
                <option key={commit.hash} value={commit.ordinal}>
                  {commit.ordinal} · {commit.message}
                </option>
              ))}
            </select>
          </label>
          <label>
            <span className="label-row">
              To
              {toMode === "latest" ? <span className="live-pill">live</span> : null}
            </span>
            <select
              value={toMode === "latest" ? "latest" : String(toMode)}
              onChange={(event) =>
                setToMode(event.target.value === "latest" ? "latest" : Number(event.target.value))
              }
            >
              <option value="latest">
                latest{latestOrdinal ? ` · #${latestOrdinal}${latestCommit ? ` ${latestCommit.message}` : ""}` : ""}
              </option>
              {commits.map((commit) => (
                <option key={commit.hash} value={commit.ordinal}>
                  {commit.ordinal} · {commit.message}
                </option>
              ))}
            </select>
          </label>
        </div>
      </section>

      <section className="viewer-grid">
        <div className="panel tree-panel">
          <div className="panel-head compact">
            <div>
              <h2>Changed Tree</h2>
              <p>{changedFiles.length} files</p>
            </div>
          </div>
          <ChangedFileTree files={changedFiles} selectedPath={selectedPath} onSelect={setSelectedPath} />
        </div>
        <div className="panel diff-panel">
          <div className="panel-head compact">
            <div>
              <h2>{selectedFile?.path ?? "Diff"}</h2>
              <p>
                {selectedFile
                  ? `${selectedFile.status} · ${selectedFile.oldVersion?.commitHash.slice(0, 7) ?? "empty"} -> ${selectedFile.newVersion?.commitHash.slice(0, 7) ?? "empty"}`
                  : "No changed file selected"}
              </p>
            </div>
          </div>
          <div className="diff-scroll">
            <DiffPane file={selectedFile} />
          </div>
        </div>
      </section>
    </main>
  );
}
