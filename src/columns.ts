// Read a file by column: one array per column instead of one object per row. Numbers go into typed
// arrays, which take less memory and are faster to add up
import { type DecodedArray, parquetRead } from "hyparquet";
import { exactDecimals } from "./decimal.js";
import {
  coalesced,
  compressors,
  type Condition,
  type FileColumn,
  matches,
  matchingRanges,
  type ParquetFile,
  type RowRange,
  type Span,
} from "./parquet.js";
import { FdlError } from "./repo.js";

type Numbers = Int32Array | Float32Array | Float64Array | BigInt64Array;

/** The values of a column, one for each row */
export type ColumnData = {
  /**
   * A typed array for int, long, float, double and decimal columns. An array of the values that
   * readRows returns, null included, for the others
   */
  values: Numbers | unknown[];
  /**
   * With a typed array that has nulls: 1 where the row has a value and 0 where it is null. The typed
   * array holds 0 there
   */
  valid?: Uint8Array;
};

/** Rows read by column */
export type Columns = { rows: number; columns: Record<string, ColumnData> };

/** How the values of a column are returned */
type Returned = {
  /**
   * Returns long columns as a Float64Array instead of a BigInt64Array. Throws on a value that a
   * number cannot hold exactly
   */
  longAsNumber?: boolean;
  /** Returns decimals as exact fixed-point strings, as readRows does */
  decimalAsString?: boolean;
};

export type ReadColumnsOptions = Partial<RowRange> &
  Returned & {
    /** The columns to read (all of them by default). Columns the table lacks are left out */
    columns?: string[];
    /** Only the rows where a column matches a condition, as readWhere matches them */
    where?: readonly [column: string, condition: Condition];
  };

/** An array for rows values of an Iceberg type */
const allocate = (type: string, rows: number, options: Returned): Numbers | unknown[] => {
  if (type === "int") return new Int32Array(rows);
  if (type === "long")
    return options.longAsNumber ? new Float64Array(rows) : new BigInt64Array(rows);
  if (type === "float") return new Float32Array(rows);
  if (type === "double") return new Float64Array(rows);
  if (type.startsWith("decimal") && !options.decimalAsString) return new Float64Array(rows);
  return Array.from({ length: rows }, () => null);
};

const exactNumber = (value: unknown): number => {
  const n = Number(value);
  if (!Number.isSafeInteger(n)) throw new FdlError(`${value} does not fit in a number`);
  return n;
};

/** Values of a column that follow each other in the file, from row `from` on */
type Chunk = { from: number; data: DecodedArray };

/** Calls each with every value of the rows given, and its place among them */
const walk = (
  chunks: Chunk[],
  { rowStart, rowEnd }: RowRange,
  picked: Uint32Array | undefined,
  each: (value: unknown, at: number) => void,
): void => {
  let p = 0;
  for (const { from, data } of chunks) {
    const end = Math.min(rowEnd, from + data.length);
    if (picked) for (; p < picked.length && picked[p]! < end; p++) each(data[picked[p]! - from], p);
    else
      for (let row = Math.max(rowStart, from); row < end; row++)
        each(data[row - from], row - rowStart);
  }
};

/** Puts the values of the rows given in one array */
const gather = (
  { type, convert }: Pick<FileColumn, "type" | "convert">,
  chunks: Chunk[],
  range: RowRange,
  picked: Uint32Array | undefined,
  options: Returned,
): ColumnData => {
  const rows = picked?.length ?? range.rowEnd - range.rowStart;
  const values = allocate(type, rows, options);
  if (Array.isArray(values)) {
    walk(chunks, range, picked, (v, at) => {
      values[at] = convert(v) ?? null;
    });
    return { values };
  }
  const valid = new Uint8Array(rows);
  let known = 0;
  const put = (set: (value: unknown, at: number) => void) =>
    walk(chunks, range, picked, (v, at) => {
      if (v === null || v === undefined) return;
      set(v, at);
      valid[at] = 1;
      known++;
    });
  if (values instanceof BigInt64Array)
    put((v, at) => {
      values[at] = typeof v === "bigint" ? v : BigInt(Number(v));
    });
  else if (type === "long")
    put((v, at) => {
      values[at] = exactNumber(v);
    });
  else
    put((v, at) => {
      values[at] = Number(v);
    });
  return known === rows ? { values } : { values, valid };
};

/** The positions of the rows to return, or undefined when it is all of them */
const pick = (
  range: RowRange,
  deleted: Set<number> | undefined,
  where: { chunks: Chunk[]; match: (value: unknown) => boolean } | undefined,
): Uint32Array | undefined => {
  if (!deleted?.size && !where) return undefined;
  const kept = new Uint8Array(range.rowEnd - range.rowStart).fill(where ? 0 : 1);
  if (where)
    walk(where.chunks, range, undefined, (v, at) => {
      if (where.match(v)) kept[at] = 1;
    });
  for (const row of deleted ?? [])
    if (row >= range.rowStart && row < range.rowEnd) kept[row - range.rowStart] = 0;
  const picked = new Uint32Array(kept.reduce((n, k) => n + k, 0));
  let n = 0;
  kept.forEach((k, at) => {
    if (k) picked[n++] = range.rowStart + at;
  });
  return picked;
};

/**
 * Columns of a row group closer together than this are read in one request. A browser waits longer
 * for another request than for the bytes between
 */
const COLUMN_GAP = 128 * 1024;

/** The spans that hold the columns in the row groups of the range. Near ones of a group are joined */
const spansOf = ({ metadata }: ParquetFile, names: string[], range: RowRange): Span[] => {
  let end = 0;
  return metadata.row_groups.flatMap((group) => {
    const start = end;
    end += Number(group.num_rows);
    if (end <= range.rowStart || start >= range.rowEnd) return [];
    return coalesced(
      group.columns.flatMap(({ meta_data: m }) => {
        if (!m || !names.includes(m.path_in_schema[0]!)) return [];
        const at = Number(m.dictionary_page_offset || m.data_page_offset);
        return [{ start: at, end: at + Number(m.total_compressed_size) }];
      }),
      COLUMN_GAP,
    );
  });
};

/** The values of the file's columns in the rows given, by the column's name in the file */
const readChunks = async (
  parquet: ParquetFile,
  names: string[],
  range: RowRange,
  exact: ReturnType<typeof exactDecimals>,
): Promise<Map<string, Chunk[]>> => {
  const chunks = new Map<string, Chunk[]>(names.map((name) => [name, []]));
  if (names.length === 0 || range.rowStart >= range.rowEnd) return chunks;
  const read = spansOf(parquet, names, range).map(({ start, end }) => ({
    start,
    end,
    data: Promise.resolve(parquet.file.slice(start, end)),
  }));
  // parquetRead reports a failed read. Here it only must not count as unhandled
  for (const { data } of read) data.catch(() => {});
  await parquetRead({
    file: {
      byteLength: parquet.file.byteLength,
      slice: async (start, end = parquet.file.byteLength) => {
        const span = read.find((s) => s.start <= start && end <= s.end);
        return span
          ? (await span.data).slice(start - span.start, end - span.start)
          : parquet.file.slice(start, end);
      },
    },
    metadata: exact?.metadata ?? parquet.metadata,
    compressors,
    columns: names,
    ...range,
    ...(exact ? { utf8: false } : {}),
    onChunk: ({ columnName, columnData, rowStart }) => {
      chunks.get(columnName)?.push({ from: rowStart, data: columnData });
    },
  });
  // Row groups arrive in any order
  for (const list of chunks.values()) list.sort((a, b) => a.from - b.from);
  return chunks;
};

/** The columns of a file. Without the manifest's columns their types are not known */
const columnsOf = ({ metadata, columns }: ParquetFile): FileColumn[] => {
  if (columns) return columns;
  let skip = 0;
  return metadata.schema.slice(1).flatMap((s) => {
    const inside = skip > 0;
    skip += (s.num_children ?? 0) - (inside ? 1 : 0);
    return inside ? [] : [{ name: s.name, type: "", physical: s.name, convert: (v: unknown) => v }];
  });
};

/** Puts parts read from the same columns after each other */
export const joined = (
  parts: Columns[],
  columns: { name: string; type: string }[],
  options: ReadColumnsOptions,
): Columns => {
  if (parts.length === 1) return parts[0]!;
  const rows = parts.reduce((n, p) => n + p.rows, 0);
  const names = wantedNames(options);
  const wanted = names ? names.flatMap((name) => columns.filter((c) => c.name === name)) : columns;
  return {
    rows,
    columns: Object.fromEntries(
      wanted.map(({ name, type }): [string, ColumnData] => {
        const values = allocate(type, rows, options);
        const valid = parts.some((p) => p.columns[name]!.valid)
          ? new Uint8Array(rows).fill(1)
          : undefined;
        let at = 0;
        for (const part of parts) {
          const from = part.columns[name]!;
          if (Array.isArray(values)) from.values.forEach((v, i) => (values[at + i] = v));
          else (values as { set: (from: unknown, at: number) => void }).set(from.values, at);
          if (from.valid) valid?.set(from.valid, at);
          at += part.rows;
        }
        return [name, valid ? { values, valid } : { values }];
      }),
    ),
  };
};

/** The names asked for, the column of where first, as readWhere returns them */
const wantedNames = ({ columns, where }: ReadColumnsOptions): string[] | undefined =>
  columns && [...new Set([...(where ? [where[0]] : []), ...columns])];

/**
 * Reads the rows given (all of them by default) by column. The rows and values are those of readRows,
 * or of readWhere with where, in one array per column. Numbers are in typed arrays when the DataFile
 * gave the table's columns, whose types say which
 */
export const readColumns = async (
  parquet: ParquetFile,
  options: ReadColumnsOptions = {},
): Promise<Columns> => {
  const table = columnsOf(parquet);
  const names = wantedNames(options);
  const wanted = names ? names.flatMap((name) => table.filter((c) => c.name === name)) : table;
  const total = Number(parquet.metadata.num_rows);
  const rowStart = Math.min(options.rowStart ?? 0, total);
  const asked = { rowStart, rowEnd: Math.max(rowStart, Math.min(options.rowEnd ?? total, total)) };
  const exact = options.decimalAsString ? exactDecimals(parquet.metadata) : undefined;
  // Decimals are read as their unscaled integers, which exact.convert makes into strings
  const convert =
    ({ physical, type, convert }: FileColumn): ((value: unknown) => unknown) =>
    (value) => {
      if (!exact?.convert || physical === undefined || !/^($|decimal|struct|list|map)/.test(type))
        return convert(value);
      const row = { [physical]: value };
      exact.convert(row);
      return convert(row[physical]);
    };
  const by = options.where && table.find((c) => c.name === options.where![0]);
  if (options.where && !by) throw new Error(`no column ${options.where[0]}`);
  const ranges = await (async () => {
    if (!options.where || !by) return [asked];
    const matched = matches(options.where[1]);
    const value = convert(by);
    const decimal =
      exact &&
      parquet.metadata.schema.some(
        (s) =>
          s.name === by.physical &&
          (s.converted_type === "DECIMAL" || s.logical_type?.type === "DECIMAL"),
      );
    const match = (v: unknown) =>
      v !== null && v !== undefined && matched(decimal ? Number(value(v)) : value(v));
    // A column added after the file was written is null in every row, and null matches nothing
    const found =
      by.physical === undefined ? [] : await matchingRanges(parquet, by.physical, options.where[1]);
    return found.flatMap((r) => {
      const range = {
        rowStart: Math.max(r.rowStart, asked.rowStart),
        rowEnd: Math.min(r.rowEnd, asked.rowEnd),
      };
      return range.rowStart < range.rowEnd ? [{ ...range, match }] : [];
    });
  })();
  const parts = await Promise.all(
    ranges.map(async (range: RowRange & { match?: (v: unknown) => boolean }): Promise<Columns> => {
      const physical = wanted.flatMap((c) => (c.physical === undefined ? [] : [c.physical]));
      const { match } = range;
      const chunks = await readChunks(parquet, physical, range, exact);
      const picked = pick(
        range,
        parquet.deleted,
        match && by?.physical !== undefined
          ? { chunks: chunks.get(by.physical)!, match }
          : undefined,
      );
      return {
        rows: picked?.length ?? range.rowEnd - range.rowStart,
        columns: Object.fromEntries(
          wanted.map((c) => [
            c.name,
            gather(
              { type: c.type, convert: convert(c) },
              (c.physical !== undefined && chunks.get(c.physical)) || [],
              range,
              picked,
              options,
            ),
          ]),
        ),
      };
    }),
  );
  return joined(parts, wanted, options);
};
