import { openRef, readVersion, type Version } from "./repo.js";
import type { Store } from "./store.js";

/** What follow returns: the version it holds and what `load` made from it */
export type Followed<T> = (
  waitUntil?: (p: Promise<unknown>) => void,
) => Promise<{ version: Version; value: T }>;

/**
 * Follows a ref and keeps what a reader derives from each version (open tables, file lists, loaded
 * rows). Each call answers with the version it holds and passes a re-read of the ref to `waitUntil`,
 * so a moved ref is picked up without waiting for it. If the re-read fails, the held version stays.
 *
 * `rev` is a full ref ("refs/heads/main", the default) or a version ID. A version ID is read once and
 * never changes. `load` runs once per version. As in openRef, only a finished load is kept: callers that
 * come before the first load of a version finishes each load it themselves, and a failed load is tried
 * again on the next call
 */
export const follow = <T>(
  store: Store,
  load: (version: Version) => T | Promise<T>,
  rev = "refs/heads/main",
): Followed<T> => {
  const ref = rev.startsWith("refs/") ? openRef(store, rev) : pinned(store, rev);
  let kept: { id: string; value: T } | undefined;
  return async (waitUntil) => {
    const version = await ref.current();
    waitUntil?.(ref.refresh().catch(console.error));
    if (kept?.id === version.record.id) return { version, value: kept.value };
    const value = await load(version);
    kept = { id: version.record.id, value };
    return { version, value };
  };
};

const pinned = (store: Store, id: string) => {
  let kept: Version | undefined;
  return {
    current: async () => (kept ??= await readVersion(store, id)),
    refresh: async () => {},
  };
};
