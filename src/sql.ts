import {
  isProject,
  projectSources,
  verifyPin,
  type ProjectInput,
  type ProjectPin,
} from "./project.js";
import { rankedPage, sortCache, type SortOptions } from "./sort-cache.js";
import { icebergDataSource } from "icebird";
import { executeSql, extractTables, parseSql } from "squirreling";
import { openCatalog } from "./resolver.js";
import { exactSource } from "./physical.js";
import { precisionPlan, withoutZone } from "./precision.js";
import {
  type Cancellation,
  type Dataset,
  datasetRoot,
  FdlError,
  resolvePackage,
  type RequestOptions,
  type ResolveOptions,
  type RegistryOptions,
} from "./repo.js";
import { wrapResult, type SqlResult } from "./result.js";
import { type RangeOptions } from "./transport.js";
export type { SqlResult, ColumnData, Columns } from "./result.js";

export type DatasetSource = RangeOptions &
  SortOptions &
  (
    | ({ url: string } & ResolveOptions)
    | ({ from: Dataset; dependency: string; trustedRoot?: string } & RequestOptions)
  );

type Query = { query(sql: string, options?: Cancellation): Promise<SqlResult> };
export type Connection = Dataset & Query;
export type MultiConnection = Query & { readonly datasets: Readonly<Record<string, Dataset>> };

async function pin(source: DatasetSource) {
  if (!("from" in source)) return resolvePackage(source.url, source);
  const { from, dependency, trustedRoot, token, fetch, signal } = source;
  const pins = await from.dependencies({ signal });
  const entry = Object.hasOwn(pins, dependency) ? pins[dependency] : undefined;
  if (!entry) throw new FdlError("Unknown dependency " + dependency);
  if (!entry.catalogUrl) throw new FdlError("Local dependency has no HTTP catalog: " + dependency);
  if (
    trustedRoot !== undefined
      ? datasetRoot(trustedRoot) !== entry.url
      : token !== undefined || fetch !== undefined
  )
    throw new FdlError("Expected matching trustedRoot for " + dependency);
  const resolved = await resolvePackage(entry.url, {
    ...source,
    version: entry.commit,
    token,
    fetch,
    signal,
  });
  const { dataset } = resolved;
  if (dataset.version !== entry.version || dataset.hash !== entry.hash || dataset.id !== entry.id)
    throw new FdlError("Dependency pin mismatch: " + dependency);
  return resolved;
}

async function open(source: DatasetSource, expected?: ProjectPin) {
  const { dataset, catalog } = await pin(source);
  if (expected) verifyPin(dataset, expected);
  const description = await dataset.describe(source);
  if (!description.resources.some((r) => r.type === "table")) {
    const { catalogUrl: _candidate, ...withoutCatalog } = dataset;
    return { dataset: withoutCatalog };
  }
  const reader = await catalog(source.signal);
  return { dataset, reader: { ...reader, sort: sortCache(source.sortCacheBytes) } };
}

function requireTables(reader: Reader | undefined) {
  if (!reader) throw new FdlError("Package has no tables");
  return reader;
}

/** Each connection fixes all its snapshots before the first query. */
export function connect(
  url: string,
  options?: ResolveOptions & RangeOptions & SortOptions,
): Promise<Connection>;
export function connect(
  sources: Readonly<Record<string, DatasetSource | string>> | ProjectInput,
  options?: Cancellation & RegistryOptions,
): Promise<MultiConnection>;
export async function connect(
  input: string | Readonly<Record<string, DatasetSource | string>> | ProjectInput,
  options: ResolveOptions & RangeOptions & SortOptions = {},
): Promise<Connection | MultiConnection> {
  if (typeof input === "string") {
    const { dataset, reader } = await open({ ...options, url: input });
    return { ...dataset, query: queryWith((table) => ({ reader: requireTables(reader), table })) };
  }
  let pins: Map<string, ProjectPin> | undefined;
  if (isProject(input)) {
    const project = projectSources(input);
    input = project.sources;
    pins = project.pins;
  }
  const entries = Object.entries(input);
  if (!entries.length || entries.some(([alias]) => !/^[a-zA-Z_][a-zA-Z_0-9]*$/.test(alias)))
    throw new FdlError("Expected one or more valid dataset aliases");
  const opened = new Map<DatasetSource | string, ReturnType<typeof open>>();
  const datasets: Record<string, Dataset> = Object.create(null);
  const readers = new Map<string, Reader | undefined>();
  await Promise.all(
    entries.map(async ([alias, inputSource]) => {
      let pending = opened.get(inputSource);
      if (!pending) {
        const source = typeof inputSource === "string" ? { url: inputSource } : inputSource;
        const signal =
          options.signal && source.signal
            ? AbortSignal.any([options.signal, source.signal])
            : (options.signal ?? source.signal);
        pending = open(
          "from" in source
            ? { ...source, signal }
            : {
                ...source,
                registry: source.registry === undefined ? options.registry : source.registry,
                signal,
              },
          pins?.get(alias),
        );
        opened.set(inputSource, pending);
      }
      const { dataset, reader } = await pending;
      datasets[alias] = dataset;
      readers.set(alias, reader);
    }),
  );
  return {
    datasets: Object.freeze(datasets),
    query: queryWith((ref) => {
      const [alias, ...parts] = ref.split(".");
      const reader = readers.get(alias);
      if (!readers.has(alias)) throw new FdlError("Unknown dataset alias " + alias);
      if (parts.length < 2 || parts.some((part) => !part || /[\\/?#]/.test(part)))
        throw new FdlError('Expected "alias.namespace.table", got ' + ref);
      return { reader: requireTables(reader), table: parts.join(".") };
    }),
  };
}

/** Use a pinned FDL REST endpoint without reading package metadata. */
export async function connectCatalog(
  url: string,
  options: RequestOptions & RangeOptions & SortOptions = {},
) {
  const reader = { ...(await openCatalog(url, options)), sort: sortCache(options.sortCacheBytes) };
  return {
    commit: reader.commit,
    catalogUrl: reader.catalogUrl,
    query: queryWith((table) => ({ reader, table })),
  };
}

type Reader = Awaited<ReturnType<typeof openCatalog>> & { sort: ReturnType<typeof sortCache> };

function queryWith(route: (ref: string) => { reader: Reader; table: string }): Query["query"] {
  return async (query, { signal } = {}) => {
    signal?.throwIfAborted();
    const text = withoutZone(query);
    const statement = parseSql({ query: text });
    const refs = [...new Set(extractTables(statement))].map((ref) => ({ ref, ...route(ref) }));
    const inputs = await Promise.all(
      refs.map(async ({ ref, reader, table }) => {
        const resolver = reader.session(signal);
        return { ref, metadata: await resolver.load(table), resolver };
      }),
    );
    signal?.throwIfAborted();
    const plan = precisionPlan(
      text,
      statement,
      inputs.map((i) => i.metadata),
    );
    let execution = plan.rewritten ?? statement;
    const tables = Object.fromEntries(
      await Promise.all(
        inputs.map(async ({ ref, metadata, resolver }) => {
          const source = plan.exact
            ? exactSource(metadata, resolver)
            : await icebergDataSource({
                tableUrl: metadata.location,
                metadata,
                resolver,
              });
          if (inputs.length === 1 && !plan.exact && source.prepareScan && source.schema) {
            const { reader, table } = refs[0];
            const page = await rankedPage(
              reader.sort,
              statement,
              table,
              metadata,
              { schema: source.schema, numRows: source.numRows, prepareScan: source.prepareScan },
              signal,
            );
            if (page) {
              execution = page.query;
              return [ref, page.source] as const;
            }
          }
          return [ref, source] satisfies [string, typeof source];
        }),
      ),
    );
    signal?.throwIfAborted();
    const inputsWithTotals = plan.sums
      ? { ...tables, [plan.sums.relation]: plan.sums.source(tables, signal) }
      : tables;
    return wrapResult(
      plan.project(executeSql({ tables: inputsWithTotals, query: execution, signal })),
    );
  };
}
