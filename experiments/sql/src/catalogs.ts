import { icebergDataSource, restCatalogConnect, restCatalogLoadTable } from "icebird";
import { executeSql, extractTables, parseSql } from "squirreling";

import { catalogAt } from "../../../src/catalog.js";
import { precisionPlan, withoutZone } from "../../../src/precision.js";
import { COMMIT, datasetRoot, FdlError, type RequestOptions } from "../../../src/repo.js";
import { transport } from "../../../src/transport.js";

type Endpoint = RequestOptions & { url: string };
type Catalog = Awaited<ReturnType<typeof restCatalogConnect>>;
type Resolver = Parameters<typeof icebergDataSource>[0]["resolver"];
type Options = {
  catalogs: Readonly<Record<string, string | Catalog | Endpoint>>;
  resolvers?: Readonly<Record<string, Resolver>>;
  query: string;
  signal?: AbortSignal;
};

/** Query quoted "alias.namespace.table" references across Iceberg REST catalogs. */
export async function queryCatalogs({ catalogs, resolvers, query, signal }: Options) {
  signal?.throwIfAborted();
  const text = withoutZone(query);
  const ast = parseSql({ query: text });
  const refs = [...new Set(extractTables(ast))].map((ref) => {
    const [alias, ...namespace] = ref.split(".");
    const table = namespace.pop();
    if (
      !alias ||
      !table ||
      !namespace.length ||
      ref.split(".").some((n) => !n || /[\\/?#]/.test(n))
    )
      throw new Error('Expected "alias.namespace.table", got ' + ref);
    if (!Object.hasOwn(catalogs, alias)) throw new Error("Unknown catalog " + alias);
    return { ref, alias, namespace, table };
  });

  const connections = new Map<string | Catalog | Endpoint, ReturnType<typeof open>>();
  async function open(entry: string | Catalog | Endpoint) {
    if (typeof entry !== "string" && !("type" in entry)) {
      const url = datasetRoot(entry.url).slice(0, -1);
      const split = url.lastIndexOf("/rest/");
      if (split < 0 || !COMMIT.test(url.slice(split + 6)))
        throw new FdlError("Expected a pinned /rest/<commit> URL");
      const send = entry.fetch ?? globalThis.fetch;
      const io = transport(url.slice(0, split + 1), {
        token: entry.token,
        fetch: (path, init) => send(path, { ...init, signal }),
      });
      const load = await catalogAt(url, io, signal);
      return {
        load: (namespace: string[], table: string) => load([...namespace, table].join("."), signal),
        resolver: { reader: io.reader },
      };
    }
    const ctx =
      typeof entry === "string"
        ? await restCatalogConnect({ url: entry, requestInit: { signal } })
        : entry;
    const previous = ctx.requestInit?.signal;
    const combined =
      signal && previous ? AbortSignal.any([previous, signal]) : (signal ?? previous);
    const catalog = { ...ctx, requestInit: { ...ctx.requestInit, signal: combined } };
    return {
      async load(namespace: string[], table: string) {
        return (await restCatalogLoadTable(catalog, { namespace, table })).metadata;
      },
      resolver: undefined,
    };
  }
  const inputs = await Promise.all(
    refs.map(async ({ ref, alias, namespace, table }) => {
      const entry = catalogs[alias];
      const pending = connections.get(entry) ?? open(entry);
      connections.set(entry, pending);
      const connection = await pending;
      signal?.throwIfAborted();
      const metadata = await connection.load(namespace, table);
      signal?.throwIfAborted();
      const resolver =
        resolvers && Object.hasOwn(resolvers, alias) ? resolvers[alias] : connection.resolver;
      return { ref, metadata, resolver };
    }),
  );
  const plan = precisionPlan(
    text,
    ast,
    inputs.map(({ metadata }) => metadata),
  );
  if (plan.exact)
    throw new FdlError("Exact precision unavailable for DECIMAL and TIMESTAMP in queryCatalogs");
  const loaded = await Promise.all(
    inputs.map(async ({ ref, metadata, resolver }) => {
      const source = await icebergDataSource({ tableUrl: metadata.location, metadata, resolver });
      return [ref, source] satisfies [string, typeof source];
    }),
  );
  signal?.throwIfAborted();
  return executeSql({ query: ast, tables: Object.fromEntries(loaded), signal });
}
