import { cachingResolver, icebergQuery, restCatalogConnect, urlResolver } from "icebird";
import { authInit, datasetRoot, FdlError, resolve, type ResolveOptions } from "./repo.js";
import { wrapResult, type SqlResult } from "./result.js";

export type { SqlResult, ColumnData, Columns } from "./result.js";

// SQL names and manifest entries are untrusted. Never forward credentials beyond
// the selected dataset, including via redirects or encoded path separators.
function scoped(path: string, base: string) {
  const url = new URL(path);
  if (!url.href.startsWith(base) || url.search || url.hash || /%(?:25|2f|5c)/i.test(url.pathname))
    throw new FdlError("Iceberg URL outside dataset");
  return url.href;
}

/** Pin a package version for the lifetime of this read-only connection. */
export async function connect(url: string, options: ResolveOptions = {}) {
  const root = datasetRoot(url);
  const requestInit = authInit(options.token);
  const dataset = await resolve(root, options);
  const catalog = await restCatalogConnect({
    url: dataset.catalogUrl,
    requestInit,
    async signRequest(path, init) {
      scoped(path, dataset.catalogUrl + "/v1/");
      return init ?? {};
    },
  });

  // Only immutable Avro metadata is reused across queries. Keep Parquet and
  // credentials out of global caches. Each query still loads the catalog table.
  const remote = urlResolver({ requestInit });
  const metadata = cachingResolver({ reader: remote.reader });
  const resolver = {
    reader(path: string, length?: number) {
      const target = scoped(path, root);
      return (target.endsWith(".avro") ? metadata : remote).reader(target, length);
    },
  };
  return {
    ...dataset,
    async query(query: string, { signal }: { signal?: AbortSignal } = {}): Promise<SqlResult> {
      signal?.throwIfAborted();
      return wrapResult(await icebergQuery({ catalog, query, resolver, signal }));
    },
  };
}
