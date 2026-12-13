// The list of refs, following https://fdl.queria.io/spec/refs#refsjson
import { FdlError, defaultBranch, isVersionId, resolve } from "./repo.js";
import type { Store } from "./store.js";

export type RefList = {
  /** The default branch, HEAD's target ("refs/heads/main") */
  head: string;
  /** Each branch and tag, by full name ("refs/tags/2025-final"), with the version ID it held */
  refs: Record<string, string>;
  /** False when the dataset has no refs.json, and only the default branch could be listed */
  complete: boolean;
};

/** A branch or tag name: levels of [a-z0-9][a-z0-9._-]*, up to 128 characters after refs/heads/ or refs/tags/ */
const REF = /^refs\/(heads|tags)\/([a-z0-9][a-z0-9._-]*(?:\/[a-z0-9][a-z0-9._-]*)*)$/;

const isRefName = (name: string) => (REF.exec(name)?.[2]?.length ?? 129) <= 128;

const parse = (text: string): unknown => {
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
};

const listed = (raw: unknown): Pick<RefList, "head" | "refs"> | null => {
  if (typeof raw !== "object" || raw === null) return null;
  const { head, refs } = raw as { head?: unknown; refs?: unknown };
  if (typeof head !== "string" || !head.startsWith("refs/heads/") || !isRefName(head)) return null;
  const entries = typeof refs === "object" && refs !== null ? Object.entries(refs) : [];
  return {
    head,
    refs: Object.fromEntries(
      entries.filter((e): e is [string, string] => isRefName(e[0]) && isVersionId(e[1])),
    ),
  };
};

/**
 * Every branch and tag, from refs.json. It is a list for finding names and may lag behind the refs:
 * to read a ref's current version, resolve the ref itself. An entry whose name or version ID is not
 * in the spec's form is left out. Without refs.json (or with one that cannot be read as a list),
 * only the default branch is listed, read from HEAD and its ref, with `complete` false
 */
export const listRefs = async (store: Store): Promise<RefList> => {
  const text = await store.text("refs.json");
  const parsed = text === null ? null : listed(parse(text));
  if (parsed) return { ...parsed, complete: true };
  const head = await defaultBranch(store);
  const id = await resolve(store, head).catch((e: unknown) => {
    if (e instanceof FdlError) return null;
    throw e;
  });
  return { head, refs: id ? { [head]: id } : {}, complete: false };
};
