import { cachingResolver, icebergDataSource } from "icebird";
import { executeSql, extractTables, parseSql } from "squirreling";
import { catalogAt } from "./catalog.js";
import { exactSource } from "./physical.js";
import { precisionPlan, withoutZone } from "./precision.js";
import {
  COMMIT,
  datasetRoot,
  FdlError,
  resolve,
  type RequestOptions,
  type ResolveOptions,
} from "./repo.js";
import { wrapResult, type SqlResult } from "./result.js";
import { transport } from "./transport.js";
export type { SqlResult, ColumnData, Columns } from "./result.js";

/** Pin a package version for the lifetime of this read-only connection. */
export async function connect(url: string, options: ResolveOptions = {}) {
  const dataset = await resolve(url, options);
  const sql = await connectCatalog(dataset.catalogUrl, options);
  return { ...dataset, query: sql.query };
}

/** Use a pinned FDL REST endpoint without reading package metadata. */
export async function connectCatalog(url: string, options: RequestOptions = {}) {
  const catalogUrl = datasetRoot(url).slice(0, -1);
  const split = catalogUrl.lastIndexOf("/rest/");
  const commit = catalogUrl.slice(split + 6);
  if (split < 0 || !COMMIT.test(commit)) throw new FdlError("expected a pinned /rest/<commit> URL");
  const root = catalogUrl.slice(0, split + 1);
  const io = transport(root, options);
  const load = await catalogAt(catalogUrl, io);
  const avro = cachingResolver({ reader: io.reader });
  const resolver = {
    reader(path: string, length?: number) {
      if (
        path.endsWith(".avro") &&
        !new URL(path).href.startsWith(root + "catalog/" + commit + "/")
      )
        throw new FdlError("Iceberg manifest outside pinned commit");
      return (path.endsWith(".avro") ? avro : io).reader(path, length);
    },
  };
  return {
    commit,
    catalogUrl,
    async query(query: string, { signal }: { signal?: AbortSignal } = {}): Promise<SqlResult> {
      signal?.throwIfAborted();
      const text = withoutZone(query);
      const statement = parseSql({ query: text });
      const inputs = await Promise.all(
        extractTables(statement).map(async (ref) => ({ ref, metadata: await load(ref, signal) })),
      );
      signal?.throwIfAborted();
      const plan = precisionPlan(
        text,
        statement,
        inputs.map((i) => i.metadata),
      );
      const tables = Object.fromEntries(
        await Promise.all(
          inputs.map(async ({ ref, metadata }) => {
            const source = plan.exact
              ? exactSource(metadata, resolver)
              : await icebergDataSource({
                  tableUrl: metadata.location,
                  metadata,
                  resolver,
                });
            return [ref, source] satisfies [string, typeof source];
          }),
        ),
      );
      signal?.throwIfAborted();
      return wrapResult(
        plan.project(executeSql({ tables, query: plan.rewritten ?? statement, signal })),
      );
    },
  };
}
