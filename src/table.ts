// Read a table as one: its rows across every data file, in the order the manifest lists the files,
// without deleted rows
import { type Columns, joined, readColumns, type ReadColumnsOptions } from "./columns.js";
import { type Condition, type OpenOptions, openParquet, readRows, readWhere } from "./parquet.js";
import { type DataFile, FdlError, tableColumns, tableFiles, type Version } from "./repo.js";
import type { Store } from "./store.js";

export type ReadTableOptions = OpenOptions & {
  /**
   * The columns to read (all of them by default). Columns the table lacks are left out, so a reader
   * can ask for a column added later. When it lacks every one of them, readTable throws
   */
  columns?: string[];
  /** Only the rows where a column matches a condition, as readWhere matches them */
  where?: readonly [column: string, condition: Condition];
};

/**
 * The row count of a table (schema.table) without deleted rows, from the manifest alone, or
 * undefined when the version has no such table
 */
export const rowCount = (version: Version, table: string): number | undefined =>
  tableFiles(version, table)?.reduce((n, f) => n + f.rows - (f.deletes?.rows ?? 0), 0);

/** The data files of a table that has at least one of the columns */
const filesWith = (version: Version, table: string, columns?: string[]): DataFile[] => {
  const files = tableFiles(version, table);
  if (!files) throw new FdlError(`no table ${table}`);
  // Rows without any column would look like an answer, for example after a typo in the only name
  const names = files[0]?.columns?.map((c) => c.name);
  if (names && columns?.length && !columns.some((c) => names.includes(c)))
    throw new FdlError(`no column ${columns.join(", ")} in ${table}`);
  return files;
};

/**
 * Reads a table (schema.table) of a version: the rows of all its data files, as readRows (or
 * readWhere) reads each. Throws when the version has no such table, or the table has none of the
 * columns
 */
export const readTable = async <T = Record<string, unknown>>(
  store: Store,
  version: Version,
  table: string,
  { columns, where, ...options }: ReadTableOptions = {},
): Promise<T[]> => {
  const files = filesWith(version, table, columns);
  const rows = await Promise.all(
    files.map(async (file) => {
      const parquet = await openParquet(store, file, options);
      return where
        ? readWhere<T>(parquet, where[0], where[1], columns)
        : readRows<T>(parquet, columns ? { columns } : {});
    }),
  );
  return rows.flat();
};

/**
 * Reads a table (schema.table) of a version by column: the rows of all its data files in one array
 * per column, as readColumns reads each. Throws as readTable does
 */
export const readTableColumns = async (
  store: Store,
  version: Version,
  table: string,
  { cache, onRead, ...options }: OpenOptions & Omit<ReadColumnsOptions, "rowStart" | "rowEnd"> = {},
): Promise<Columns> => {
  const files = filesWith(version, table, options.columns);
  const open = { ...(cache ? { cache } : {}), ...(onRead ? { onRead } : {}) };
  const parts = await Promise.all(
    files.map(async (file) => readColumns(await openParquet(store, file, open), options)),
  );
  return joined(parts, tableColumns(version, table) ?? [], options);
};
