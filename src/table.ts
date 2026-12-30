// Read a table as one: its rows across every data file, in Iceberg manifest order,
// without deleted rows
import { type Condition, type OpenOptions, openParquet, readRows, readWhere } from "./parquet.js";
import { FdlError, tableFiles, type Version } from "./repo.js";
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
 * The row count of a table (schema.table) without deleted rows, from Iceberg, or
 * undefined when the version has no such table
 */
export const rowCount = async (version: Version, table: string): Promise<number | undefined> =>
  (await tableFiles(version, table))?.reduce((n, f) => n + f.rows - (f.deleted?.size ?? 0), 0);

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
  if (store !== version.store) throw new FdlError("use the store that opened this version");
  const files = await tableFiles(version, table);
  if (!files) throw new FdlError(`no table ${table}`);
  // Rows without any column would look like an answer, for example after a typo in the only name
  const names = files[0]?.columns?.map((c) => c.name);
  if (names && columns?.length && !columns.some((c) => names.includes(c)))
    throw new FdlError(`no column ${columns.join(", ")} in ${table}`);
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
