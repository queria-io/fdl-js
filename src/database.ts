import { open, type Version } from "./repo.js";
import { type HttpOptions, NotFoundError, type Store } from "./store.js";
import { readTable } from "./table.js";

type Rows = readonly Readonly<Record<string, unknown>>[];

export type Database = {
  readonly version: Version;
  /** Read a whole table once. The returned rows are shared by all callers. */
  table: (name: string) => Promise<Rows>;
  /** Read several tables in parallel, keyed by schema.table. */
  tables: (names: readonly string[]) => Promise<Record<string, Rows>>;
};

/**
 * Resolve a version ID or ref once (default HEAD). Each handle shares pending
 * and successful reads across table() and tables(). Failed reads can be retried.
 * In Workers, open a separate handle inside each request handler.
 */
export const openDatabase = async (store: Store, ref = "HEAD"): Promise<Database> => {
  const version = await open(store, ref);
  const reads = new Map<string, Promise<Rows>>();
  const table = (name: string) => {
    const existing = reads.get(name);
    if (existing) return existing;
    const pending = readTable(store, version, name).catch((error) => {
      reads.delete(name);
      throw error;
    });
    reads.set(name, pending);
    return pending;
  };
  return {
    version,
    table,
    tables: async (names) =>
      Object.fromEntries(await Promise.all(names.map(async (name) => [name, await table(name)]))),
  };
};

/**
 * Download a small, immutable HTTP snapshot into memory. The caller supplies
 * the complete set of keys. No read falls through to the network.
 */
export const preloadStore = async (
  root: string,
  paths: readonly string[],
  { fetch: get = fetch, headers }: HttpOptions = {},
): Promise<Store> => {
  const base = new URL(root);
  if (
    !["http:", "https:"].includes(base.protocol) ||
    !base.href.endsWith("/") ||
    base.search ||
    base.hash ||
    base.username ||
    base.password
  )
    throw new Error("expected an HTTP dataset root ending in /");
  const keys = [...new Set(paths)];
  // Validate the entire list before issuing any request. Treat keys as literal paths.
  for (const key of keys) {
    if (
      /[\\?#:\p{Cc}\p{Cs}]/u.test(key) ||
      key.split("/").some((part) => !part || part === "." || part === "..")
    )
      throw new Error(`invalid snapshot key: ${key}`);
  }
  const data = new Map<string, ArrayBuffer>();
  await Promise.all(
    keys.map(async (key) => {
      const url = new URL(key.split("/").map(encodeURIComponent).join("/"), base);
      const response = await get(url.href, { headers, redirect: "error" });
      if (response.status === 404) throw new NotFoundError(key);
      if (response.status !== 200) throw new Error(`${response.status} ${key}`);
      data.set(key, await response.arrayBuffer());
    }),
  );
  return {
    id: base.href,
    text: async (key) => {
      const bytes = data.get(key);
      return bytes ? new TextDecoder().decode(bytes) : null;
    },
    size: async (key) => data.get(key)?.byteLength ?? null,
    range: async (key, offset, length) => {
      const bytes = data.get(key);
      if (!bytes) throw new NotFoundError(key);
      if (
        !Number.isSafeInteger(offset) ||
        !Number.isSafeInteger(length) ||
        offset < 0 ||
        length < 0 ||
        offset + length > bytes.byteLength
      )
        throw new RangeError(`invalid range for ${key}`);
      return bytes.slice(offset, offset + length);
    },
  };
};
