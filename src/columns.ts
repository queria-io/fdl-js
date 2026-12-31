import { parquetSchema } from "hyparquet";
import { type Condition, type ParquetFile, type RowRange, readRows, readWhere } from "./parquet.js";
import { type Column, FdlError } from "./repo.js";

type Numbers = Int32Array | Float32Array | Float64Array | BigInt64Array;

/** The values of a column, one for each row */
export type ColumnData = {
  /**
   * Typed arrays for numbers and microsecond timestamps. Other values, including exact
   * decimal strings, are returned in arrays with nulls.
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
  /** Returns timestamp and timestamptz as signed microseconds since the epoch */
  timestampAsMicros?: boolean;
};

export type ReadColumnsOptions = Partial<RowRange> &
  Returned & {
    /** The columns to read (all of them by default). Columns the table lacks are left out */
    columns?: string[];
    /** Only the rows where a column matches a condition, as readWhere matches them */
    where?: readonly [column: string, condition: Condition];
  };

/** Storage for the values of an Iceberg type */
const allocate = (type: string, rows: number, options: Returned): Numbers | unknown[] => {
  if (type === "int") return new Int32Array(rows);
  if (type === "long")
    return options.longAsNumber ? new Float64Array(rows) : new BigInt64Array(rows);
  if (type === "float") return new Float32Array(rows);
  if (type === "double") return new Float64Array(rows);
  if (type.startsWith("decimal") && !options.decimalAsString) return new Float64Array(rows);
  if (
    options.timestampAsMicros &&
    ["timestamp", "timestamptz", "timestamp_ns", "timestamptz_ns"].includes(type)
  )
    return new BigInt64Array(rows);
  return [];
};

const exactNumber = (value: unknown): number => {
  const n = Number(value);
  if (!Number.isSafeInteger(n)) throw new FdlError(`${value} does not fit in a number`);
  return n;
};

/** Append projected batches to a single set of vectors. A filter may make the final size unknown. */
export const createColumns = (
  fields: readonly Pick<Column, "name" | "type">[],
  options: ReadColumnsOptions,
  capacity = 0,
) => {
  let rows = 0;
  const data: ColumnData[] = fields.map(({ type }) => ({
    values: allocate(type, capacity, options),
  }));
  return {
    append(count: number, get: (columnIndex: number, row: number) => unknown): void {
      const end = rows + count;
      if (end > capacity) capacity = Math.max(end, capacity * 2);
      data.forEach((column, index) => {
        const { type } = fields[index]!;
        if (Array.isArray(column.values)) {
          for (let i = 0; i < count; i++) column.values.push(get(index, i) ?? null);
          return;
        }
        if (column.values.length < end) {
          const previous = column.values;
          if (previous instanceof BigInt64Array) {
            column.values = new BigInt64Array(capacity);
            column.values.set(previous);
          } else {
            const next =
              previous instanceof Int32Array
                ? new Int32Array(capacity)
                : previous instanceof Float32Array
                  ? new Float32Array(capacity)
                  : new Float64Array(capacity);
            next.set(previous);
            column.values = next;
          }
          if (column.valid) {
            const valid = new Uint8Array(capacity).fill(1);
            valid.set(column.valid);
            column.valid = valid;
          }
        }
        const { values } = column;
        for (let i = 0; i < count; i++) {
          const value = get(index, i);
          if (value == null) {
            column.valid ??= new Uint8Array(capacity).fill(1);
            column.valid[rows + i] = 0;
          } else if (values instanceof BigInt64Array) {
            const integer = typeof value === "bigint" ? value : BigInt(exactNumber(value));
            if (BigInt.asIntN(64, integer) !== integer)
              throw new FdlError("value outside signed 64-bit range");
            values[rows + i] = integer;
          } else {
            values[rows + i] = type === "long" ? exactNumber(value) : Number(value);
          }
        }
      });
      rows = end;
    },
    finish(): Columns {
      return {
        rows,
        columns: Object.fromEntries(
          fields.map(({ name }, index) => {
            const { values, valid } = data[index]!;
            return [
              name,
              {
                values: values.length === rows ? values : values.slice(0, rows),
                ...(valid ? { valid: valid.length === rows ? valid : valid.slice(0, rows) } : {}),
              },
            ];
          }),
        ),
      };
    },
  };
};

/** Read one already opened Parquet file. Table scans append batches directly instead. */
export const readColumns = async (
  parquet: ParquetFile,
  options: ReadColumnsOptions = {},
): Promise<Columns> => {
  const source = {
    ...parquet,
    decimalAsString: options.decimalAsString ?? parquet.decimalAsString,
    timestampAsMicros: options.timestampAsMicros ?? parquet.timestampAsMicros,
  };
  const returned = {
    decimalAsString: source.decimalAsString,
    timestampAsMicros: source.timestampAsMicros,
    longAsNumber: options.longAsNumber,
  };
  const fields =
    parquet.columns?.map(({ name, type }) => ({ name, type: type ?? "" })) ??
    parquetSchema(parquet.metadata).children.map(({ element }) => ({
      name: element.name,
      type: "",
    }));
  const { columns, where } = options;
  if (where && !fields.some(({ name }) => name === where[0]))
    throw new FdlError(`no column ${where[0]}`);
  const requested = columns && new Set(where ? [where[0], ...columns] : columns);
  const wanted = requested ? fields.filter(({ name }) => requested.has(name)) : fields;
  const names = wanted.map(({ name }) => name);
  const rowStart = Math.max(0, options.rowStart ?? 0);
  const rowEnd = Math.min(options.rowEnd ?? Infinity, Number(parquet.metadata.num_rows));
  if (rowEnd <= rowStart) return createColumns(wanted, returned).finish();
  const range = { rowStart, rowEnd };
  const rows = where
    ? await readWhere(source, where[0], where[1], names, range)
    : await readRows(source, { ...range, columns: names });
  const output = createColumns(wanted, returned, rows.length);
  output.append(rows.length, (column, row) => rows[row]![names[column]!]);
  return output.finish();
};
