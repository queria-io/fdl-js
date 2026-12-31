import { icebergDataSource } from "icebird";
import { executeSql, extractTables, parseSql } from "squirreling";
import { catalogAt } from "./catalog.js";
import { exactSource } from "./physical.js";
import { precisionPlan, withoutZone } from "./precision.js";
import {
  type Cancellation,
  type Dataset,
  COMMIT,
  datasetRoot,
  FdlError,
  resolve,
  type RequestOptions,
  type ResolveOptions,
} from "./repo.js";
import { wrapResult, type SqlResult } from "./result.js";
import { transport, type RangeOptions } from "./transport.js";
export type { SqlResult, ColumnData, Columns } from "./result.js";

export type DatasetSource = RangeOptions &
  (
    | ({ url: string } & ResolveOptions)
    | ({ from: Dataset; dependency: string; trustedRoot?: string } & RequestOptions)
  );

type Query = { query(sql: string, options?: Cancellation): Promise<SqlResult> };
export type Connection = Dataset & Query;
export type MultiConnection = Query & { readonly datasets: Readonly<Record<string, Dataset>> };

async function pin(source: DatasetSource): Promise<Dataset> {
  if (!("from" in source)) return resolve(source.url, source);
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
  const dataset = await resolve(entry.url, { version: entry.commit, token, fetch, signal });
  if (
    dataset.version !== entry.version ||
    dataset.hash !== entry.hash ||
    (dataset.id !== undefined && dataset.id !== entry.id)
  )
    throw new FdlError("Dependency pin mismatch: " + dependency);
  return dataset;
}

async function open(source: DatasetSource) {
  const dataset = await pin(source);
  const reader = await openCatalog(dataset.catalogUrl, source);
  return { dataset, reader };
}

/** Each connection fixes all its snapshots before the first query. */
export function connect(url: string, options?: ResolveOptions & RangeOptions): Promise<Connection>;
export function connect(
  sources: Readonly<Record<string, DatasetSource>>,
  options?: Cancellation,
): Promise<MultiConnection>;
export async function connect(
  input: string | Readonly<Record<string, DatasetSource>>,
  options: ResolveOptions & RangeOptions = {},
): Promise<Connection | MultiConnection> {
  if (typeof input === "string") {
    const dataset = await resolve(input, options);
    const sql = await connectCatalog(dataset.catalogUrl, options);
    return { ...dataset, query: sql.query };
  }
  const entries = Object.entries(input);
  if (!entries.length || entries.some(([alias]) => !/^[a-zA-Z_][a-zA-Z_0-9]*$/.test(alias)))
    throw new FdlError("Expected one or more valid dataset aliases");
  const opened = new Map<DatasetSource, ReturnType<typeof open>>();
  const datasets: Record<string, Dataset> = Object.create(null);
  const readers = new Map<string, Reader>();
  await Promise.all(
    entries.map(async ([alias, source]) => {
      let pending = opened.get(source);
      if (!pending) {
        const signal =
          options.signal && source.signal
            ? AbortSignal.any([options.signal, source.signal])
            : (options.signal ?? source.signal);
        pending = open({ ...source, signal });
      }
      opened.set(source, pending);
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
      if (!reader) throw new FdlError("Unknown dataset alias " + alias);
      if (parts.length < 2 || parts.some((part) => !part || /[\\/?#]/.test(part)))
        throw new FdlError('Expected "alias.namespace.table", got ' + ref);
      return { reader, table: parts.join(".") };
    }),
  };
}

/** Use a pinned FDL REST endpoint without reading package metadata. */
export async function connectCatalog(url: string, options: RequestOptions & RangeOptions = {}) {
  const reader = await openCatalog(url, options);
  return {
    commit: reader.commit,
    catalogUrl: reader.catalogUrl,
    query: queryWith((table) => ({ reader, table })),
  };
}

type Reader = Awaited<ReturnType<typeof openCatalog>>;
async function openCatalog(url: string, options: RequestOptions & RangeOptions) {
  const catalogUrl = datasetRoot(url).slice(0, -1);
  const split = catalogUrl.lastIndexOf("/rest/");
  const commit = catalogUrl.slice(split + 6);
  if (split < 0 || !COMMIT.test(commit)) throw new FdlError("expected a pinned /rest/<commit> URL");
  const root = catalogUrl.slice(0, split + 1);
  const io = transport(root, options);
  const load = await catalogAt(catalogUrl, io, options.signal);
  const resolver = (signal?: AbortSignal) => ({
    reader(path: string, length?: number) {
      if (
        path.endsWith(".avro") &&
        !new URL(path).href.startsWith(root + "catalog/" + commit + "/")
      )
        throw new FdlError("Iceberg manifest outside pinned commit");
      return io.reader(path, length, signal);
    },
  });
  return { commit, catalogUrl, load, resolver };
}

function queryWith(route: (ref: string) => { reader: Reader; table: string }): Query["query"] {
  return async (query, { signal } = {}) => {
    signal?.throwIfAborted();
    const text = withoutZone(query);
    const statement = parseSql({ query: text });
    const refs = [...new Set(extractTables(statement))].map((ref) => ({ ref, ...route(ref) }));
    const inputs = await Promise.all(
      refs.map(async ({ ref, reader, table }) => ({
        ref,
        metadata: await reader.load(table, signal),
        resolver: reader.resolver(signal),
      })),
    );
    signal?.throwIfAborted();
    const plan = precisionPlan(
      text,
      statement,
      inputs.map((i) => i.metadata),
    );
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
          return [ref, source] satisfies [string, typeof source];
        }),
      ),
    );
    signal?.throwIfAborted();
    return wrapResult(
      plan.project(executeSql({ tables, query: plan.rewritten ?? statement, signal })),
    );
  };
}
