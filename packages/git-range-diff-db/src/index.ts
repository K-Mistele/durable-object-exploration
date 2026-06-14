import { createStateSchema } from "@durable-streams/state";
import { z } from "zod";

export const GIT_RANGE_DIFF_DB_PROTOCOL = "git-range-diff-db-v1" as const;

export const artifactPointerSchema = z.object({
  namespace: z.string().optional(),
  repo: z.string(),
  commit: z.string(),
  path: z.string(),
  blobHash: z.string().optional(),
});

export const textContentSchema = z.object({
  kind: z.literal("text"),
  text: z.string(),
});

export const binaryContentSchema = z.object({
  kind: z.literal("binary"),
  byteLength: z.number().optional(),
  artifactPointer: artifactPointerSchema.optional(),
});

export const fileContentSchema = z.discriminatedUnion("kind", [
  textContentSchema,
  binaryContentSchema,
]);

export const branchSchema = z.object({
  id: z.string(),
  protocol: z.literal(GIT_RANGE_DIFF_DB_PROTOCOL),
  workspace: z.string(),
  repo: z.string(),
  ref: z.string(),
  baseCommit: z.string(),
  baseOrdinal: z.number(),
  headCommit: z.string(),
  headOrdinal: z.number(),
  updatedAt: z.string(),
});

export const commitSchema = z.object({
  id: z.string(),
  workspace: z.string(),
  repo: z.string(),
  ref: z.string(),
  hash: z.string(),
  parents: z.array(z.string()),
  ordinal: z.number(),
  message: z.string(),
  authorName: z.string(),
  authorEmail: z.string(),
  committerName: z.string(),
  committerEmail: z.string(),
  authoredAt: z.number(),
  committedAt: z.number(),
});

export const fileVersionSchema = z.object({
  id: z.string(),
  workspace: z.string(),
  repo: z.string(),
  ref: z.string(),
  commitHash: z.string(),
  ordinal: z.number(),
  path: z.string(),
  previousPath: z.string().optional(),
  change: z.enum(["base", "added", "modified", "deleted", "renamed"]),
  content: fileContentSchema.nullable(),
  mode: z.string().optional(),
  language: z.string().optional(),
});

export const hydrationStatusSchema = z.object({
  id: z.string(),
  workspace: z.string(),
  repo: z.string(),
  ref: z.string(),
  commitHash: z.string().optional(),
  status: z.enum(["processing", "ready", "error"]),
  message: z.string().optional(),
  updatedAt: z.string(),
});

export type ArtifactPointer = z.infer<typeof artifactPointerSchema>;
export type TextContent = z.infer<typeof textContentSchema>;
export type BinaryContent = z.infer<typeof binaryContentSchema>;
export type FileContent = z.infer<typeof fileContentSchema>;
export type Branch = z.infer<typeof branchSchema>;
export type Commit = z.infer<typeof commitSchema>;
export type FileVersion = z.infer<typeof fileVersionSchema>;
export type HydrationStatus = z.infer<typeof hydrationStatusSchema>;

export const gitRangeDiffStateSchema = createStateSchema({
  branch: {
    schema: branchSchema,
    type: "branch",
    primaryKey: "id",
  },
  commits: {
    schema: commitSchema,
    type: "commit",
    primaryKey: "id",
  },
  fileVersions: {
    schema: fileVersionSchema,
    type: "file_version",
    primaryKey: "id",
  },
  hydrationStatus: {
    schema: hydrationStatusSchema,
    type: "hydration_status",
    primaryKey: "id",
  },
});

export function makeBranchId(workspace: string, repo: string, ref: string) {
  return `${workspace}:${repo}:${ref}`;
}

export function makeCommitId(commitHash: string) {
  return commitHash;
}

export function makeFileVersionId(commitHash: string, pathKey: string) {
  return `${commitHash}:${pathKey}`;
}

export function makeHydrationStatusId(repo: string, ref: string, commitHash: string) {
  return `${repo}:${ref}:${commitHash}`;
}
