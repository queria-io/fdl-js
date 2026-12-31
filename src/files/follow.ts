import { currentCommit, ExpiredError, open, type Version } from "./repo.js";
import type { Store } from "./store.js";

/** What follow returns: the version it holds and what `load` made from it */
export type Followed<T> = (
  waitUntil?: (p: Promise<unknown>) => void,
) => Promise<{ version: Version; value: T }>;

/** The version list is read again at most this often */
const REFRESH_MS = 60_000;

/**
 * Follows the latest version (or the highest one in a range such as "^2") and keeps what a reader
 * derives from it (open tables, file lists, loaded rows). Each call answers at once with the version
 * it holds. At most once a minute it also reads the version list again and passes that read to
 * `waitUntil`. A new version is loaded there and replaces the held one only when `load` has finished,
 * so when the read or `load` fails, the held version stays and the promise given to `waitUntil`
 * rejects. A version number or a commit ID is loaded once.
 *
 * When that read finds that the held version was withdrawn or expired and no other takes its place,
 * the held version is let go, and the next call throws ExpiredError with the reason.
 *
 * Only finished loads are kept and shared. On Workers, a Promise started by one request never settles
 * in another once the first request ends, so calls that come before the first load finishes each load
 * it themselves
 */
export const follow = <T>(
  store: Store,
  load: (version: Version) => T | Promise<T>,
  rev = "latest",
  tables?: readonly string[],
): Followed<T> => {
  type Held = { version: Version; value: T };
  let held: Held | undefined;
  let checked = 0;
  const keep = async (version: Version): Promise<Held> => {
    const loaded = { version, value: await load(version) };
    held = loaded;
    return loaded;
  };
  const refresh = async () => {
    try {
      const commit = await currentCommit(store, rev);
      if (commit !== held?.version.commit) await keep(await open(store, commit, tables));
    } catch (error) {
      if (error instanceof ExpiredError) held = undefined;
      throw error;
    }
  };
  return async (waitUntil) => {
    if (!held) {
      const first = await keep(await open(store, rev, tables));
      checked = Date.now();
      return first;
    }
    const answer = held;
    if (waitUntil && Date.now() - checked >= REFRESH_MS) {
      checked = Date.now();
      waitUntil(refresh());
    }
    return answer;
  };
};
