import { cachingResolver, icebergDataSource } from "icebird";
import { executeSql, extractTables, parseSql } from "squirreling";
import { catalogAt } from "./catalog.js";
import { exactSource } from "./physical.js";
import { precisionPlan, withoutZone } from "./precision.js";
import { resolve, type ResolveOptions } from "../../../src/repo.js";
import { wrapResult, type SqlResult } from "./result.js";
import { transport } from "./transport.js";
export type { SqlResult, ColumnData, Columns } from "./result.js";

/** Pin a package version for the lifetime of this read-only connection. */
export async function connect(url: string, options: ResolveOptions = {}) {
  const io = transport(url, options);
  const dataset = await resolve(url, options);
  const load = await catalogAt(dataset.catalogUrl, io);
  const avro = cachingResolver({ reader: io.reader });
  const resolver = {
    reader(path: string, length?: number) {
      return (path.endsWith(".avro") ? avro : io).reader(path, length);
    },
  };
  return {
    ...dataset,
    async query(query: string, { signal }: { signal?: AbortSignal } = {}): Promise<SqlResult> {
      signal?.throwIfAborted();
      const text = withoutZone(query);
      const statement = parseSql({ query: text });
      const inputs = await Promise.all(
        extractTables(statement).map(async (ref) => ({ ref, metadata: await load(ref) })),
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
