import { icebergDataSource, restCatalogConnect, restCatalogLoadTable } from "icebird";
import { executeSql, extractTables, parseSql } from "squirreling";

type Catalog = Awaited<ReturnType<typeof restCatalogConnect>>;
type Resolver = Parameters<typeof icebergDataSource>[0]["resolver"];
type Options = {
  catalogs: Readonly<Record<string, string | Catalog>>;
  resolvers?: Readonly<Record<string, Resolver>>;
  query: string;
  signal?: AbortSignal;
};

/** Query quoted "alias.namespace.table" references across Iceberg REST catalogs. */
export async function queryCatalogs({ catalogs, resolvers, query, signal }: Options) {
  signal?.throwIfAborted();
  const ast = parseSql({ query });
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

  const connections = new Map<string, Promise<Catalog>>();
  function connect(alias: string) {
    const entry = catalogs[alias];
    if (typeof entry !== "string") return entry;
    const existing = connections.get(entry);
    if (existing) return existing;
    const pending = restCatalogConnect({ url: entry, requestInit: { signal } });
    connections.set(entry, pending);
    return pending;
  }

  const loaded = await Promise.all(
    refs.map(async ({ ref, alias, namespace, table }) => {
      const catalog = await connect(alias);
      signal?.throwIfAborted();
      const { metadata } = await restCatalogLoadTable(catalog, { namespace, table });
      signal?.throwIfAborted();
      const resolver = resolvers && Object.hasOwn(resolvers, alias) ? resolvers[alias] : undefined;
      const source = await icebergDataSource({ tableUrl: metadata.location, metadata, resolver });
      return [ref, source] satisfies [string, typeof source];
    }),
  );
  signal?.throwIfAborted();
  return executeSql({ query: ast, tables: Object.fromEntries(loaded), signal });
}
