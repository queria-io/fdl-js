// Where a dataset is read from

/**
 * A read-only view of a dataset's root. Keys are the layout's paths relative
 * to the root (datapackage.json, datapackage-<ID>.json, tables/...)
 */
export type Store = {
  /**
   * Names the place the store reads from (an http store's root, say). Caches shared between
   * stores, such as a FooterCache, file entries under it, so one dataset's files are never taken
   * for another's
   */
  readonly id?: string;
  /** The object as text, or null when it is missing */
  text: (key: string) => Promise<string | null>;
  /** The object's size in bytes, or null when it is missing */
  size: (key: string) => Promise<number | null>;
  /** Bytes [offset, offset + length) of the object. Throws when it is missing */
  range: (key: string, offset: number, length: number) => Promise<ArrayBuffer>;
};

export class NotFoundError extends Error {
  constructor(readonly key: string) {
    super(`not found: ${key}`);
  }
}

/** Calls f again once when it fails. Object stores fail now and then for a moment */
export const retryOnce = <T>(f: () => Promise<T>): Promise<T> => f().catch(() => f());

/** The part of an R2 binding (or anything shaped like it) that a reader needs */
export type R2Like = {
  get: (
    key: string,
    options?: { range?: { offset: number; length: number } },
  ) => Promise<{ text: () => Promise<string>; arrayBuffer: () => Promise<ArrayBuffer> } | null>;
  head: (key: string) => Promise<{ size: number } | null>;
};

/**
 * A dataset in an R2 bucket (a Workers binding), under prefix (ending in "/", or ""). Give an id
 * naming the bucket too when stores in several buckets share a cache
 */
export const r2Store = (bucket: R2Like, prefix = "", id = `r2:${prefix}`): Store => ({
  id,
  text: async (key) => {
    const o = await retryOnce(() => bucket.get(prefix + key));
    return o ? o.text() : null;
  },
  size: async (key) => (await retryOnce(() => bucket.head(prefix + key)))?.size ?? null,
  range: async (key, offset, length) => {
    const o = await retryOnce(() => bucket.get(prefix + key, { range: { offset, length } }));
    if (!o) throw new NotFoundError(prefix + key);
    return o.arrayBuffer();
  },
});

export type HttpOptions = {
  fetch?: typeof fetch;
  /** Sent with every request, for example an Authorization header */
  headers?: Record<string, string>;
};

/**
 * Whether a cache can keep the object at key for good, as it can data files. The version list changes
 * with each version. What describes one version (its manifest and Iceberg metadata) may be replaced or
 * deleted along with the version's data, so a cache keeps it for a minute at most
 */
export const isImmutable = (key: string): boolean =>
  !/^(datapackage(-[^/]*)?\.json$|(commits|catalog|rest)\/)/.test(key);

/** A dataset served over HTTP at root (ending in "/") */
export const httpStore = (
  root: string,
  { fetch: f = fetch, headers = {} }: HttpOptions = {},
): Store => {
  const base = new URL(root);
  // The URL of key, which must stay under root: a key the URL parser would move elsewhere (with
  // dot segments, a query or a fragment) is refused, so headers are never sent to another place
  const url = (key: string) => {
    const target = new URL(root + key);
    if (
      target.origin !== base.origin ||
      !target.pathname.startsWith(base.pathname) ||
      target.search !== base.search ||
      target.hash !== ""
    )
      throw new Error(`not a key under ${root}: ${JSON.stringify(key)}`);
    return target.href;
  };
  const request = (key: string, init: RequestInit = {}) => {
    const href = url(key);
    return retryOnce(async () => {
      const res = await f(href, { ...init, headers: { ...headers, ...init.headers } });
      if (res.status >= 500) throw new Error(`${res.status} ${root + key}`);
      return res;
    });
  };
  const ok = (res: Response, key: string) => {
    if (res.status === 404) return false;
    if (!res.ok) throw new Error(`${res.status} ${root + key}`);
    return true;
  };
  return {
    id: base.href,
    text: async (key) => {
      // The version list says which versions are withdrawn, so a cached manifest is safe to read
      const res = await request(key, key === "datapackage.json" ? { cache: "no-store" } : {});
      return ok(res, key) ? res.text() : null;
    },
    size: async (key) => {
      const res = await request(key, { method: "HEAD" });
      if (!ok(res, key)) return null;
      const length = res.headers.get("content-length");
      if (length === null) throw new Error(`no content-length for ${root + key}`);
      return Number(length);
    },
    range: async (key, offset, length) => {
      const res = await request(key, {
        headers: { range: `bytes=${offset}-${offset + length - 1}` },
      });
      if (!ok(res, key)) throw new NotFoundError(root + key);
      const body = await res.arrayBuffer();
      // A server that ignores Range sends the whole object
      return res.status === 206 ? body : body.slice(offset, offset + length);
    },
  };
};
