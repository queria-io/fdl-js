// Read a table as one: its rows across every data file, in the order tables.json lists the files,
// without deleted rows. Files wholly before the offset are skipped by the row counts in
// tables.json, so they are never opened
import { type Filter, type OpenOptions, openParquet, readFilter, readRows } from "./parquet.js";
import { type DataFile, FdlError, type Version, tableFiles } from "./repo.js";
import type { Store } from "./store.js";

export type ReadTableOptions = OpenOptions & {
  /** The columns to read (all of them by default). Columns the table lacks are left out */
  columns?: string[];
  /** Rows to skip from the start of the table, after deleted rows are left out */
  offset?: number;
  /** The most rows to return */
  limit?: number;
  /** Only the rows that match, as readFilter matches them. offset and limit count matching rows */
  filter?: Filter;
};

/** The rows of a data file that are not deleted, from tables.json */
const liveRows = (file: DataFile) => file.rows - (file.deletes?.rows ?? 0);

/**
 * The row count of a table (schema.table) without deleted rows, from tables.json alone, or
 * undefined when the version has no such table
 */
export const rowCount = (version: Pick<Version, "config" | "files">, table: string) =>
  tableFiles(version, table)?.reduce((n, f) => n + liveRows(f), 0);

/** The position in the file of its index-th row that is not deleted; deleted is sorted */
const physicalIndex = (index: number, deleted: readonly number[]) =>
  deleted.reduce((p, d) => (d <= p ? p + 1 : p), index);

const count = (value: number | undefined, name: string, fallback: number) => {
  if (value === undefined) return fallback;
  if (!Number.isSafeInteger(value) || value < 0)
    throw new FdlError(`${name} is a whole number of rows, 0 or more: ${value}`);
  return value;
};

/** The rows [start, end) of a file, counted without its deleted rows */
const readLive = async <T>(
  store: Store,
  file: DataFile,
  start: number,
  end: number,
  options: ReadTableOptions,
): Promise<T[]> => {
  const parquet = await openParquet(store, file, options);
  const deleted = parquet.deleted ? [...parquet.deleted].sort((a, b) => a - b) : [];
  const rowStart = physicalIndex(start, deleted);
  const rowEnd = physicalIndex(end - 1, deleted) + 1;
  return readRows<T>(parquet, {
    rowStart,
    rowEnd,
    ...(options.columns ? { columns: options.columns } : {}),
  });
};

/**
 * Reads a table (schema.table) of a version: the rows of all its data files, in their order in
 * tables.json, without deleted rows, as readRows reads them (renamed columns under their new
 * names, columns added later with their defaults). offset and limit count rows as the table
 * holds them; only the files they reach are opened, and only the row groups they reach are read.
 * With a filter, only the matching rows are returned, and offset and limit count those. Throws
 * when the version has no such table
 */
export const readTable = async <T = Record<string, unknown>>(
  store: Store,
  version: Pick<Version, "config" | "files">,
  table: string,
  options: ReadTableOptions = {},
): Promise<T[]> => {
  const files = tableFiles(version, table);
  if (!files) throw new FdlError(`no table ${table}`);
  const offset = count(options.offset, "offset", 0);
  const limit = count(options.limit, "limit", Infinity);
  const { filter } = options;
  if (filter) return filtered<T>(store, files, filter, offset, limit, options);
  // Where each file's rows start in the table, from tables.json
  const starts = files.reduce<number[]>((s, f) => [...s, s.at(-1)! + liveRows(f)], [0]);
  const end = Math.min(offset + limit, starts.at(-1)!);
  const reads = files.flatMap((file, i) => {
    const from = Math.max(offset, starts[i]!) - starts[i]!;
    const to = Math.min(end, starts[i + 1]!) - starts[i]!;
    return from < to ? [readLive<T>(store, file, from, to, options)] : [];
  });
  return (await Promise.all(reads)).flat();
};

const matching = async <T>(
  store: Store,
  file: DataFile,
  filter: Filter,
  options: ReadTableOptions,
): Promise<T[]> => readFilter<T>(await openParquet(store, file, options), filter, options.columns);

/**
 * The matching rows [offset, offset + limit). Which files hold them is not known before they are
 * read, so with a limit the files are read one after another until it is reached
 */
const filtered = async <T>(
  store: Store,
  files: DataFile[],
  filter: Filter,
  offset: number,
  limit: number,
  options: ReadTableOptions,
): Promise<T[]> => {
  if (limit === 0) return [];
  const want = offset + limit;
  if (want === Infinity)
    return (await Promise.all(files.map((f) => matching<T>(store, f, filter, options))))
      .flat()
      .slice(offset);
  const next = async (i: number, found: T[]): Promise<T[]> =>
    i === files.length || found.length >= want
      ? found
      : next(i + 1, [...found, ...(await matching<T>(store, files[i]!, filter, options))]);
  return (await next(0, [])).slice(offset, want);
};
