import { icebergDataSource } from "icebird";
import { readBatchColumn, selectedRowCount, valueAt, type ExprNode } from "squirreling";
import { createColumns, type Columns, type ReadColumnsOptions } from "./columns.js";
import { openIceberg, dataFiles, type IcebergTable } from "./iceberg.js";
import {
  type Condition,
  type OpenOptions,
  checkCondition,
  matches,
  openParquet,
  readRows,
  readWhere,
} from "./parquet.js";
import { FdlError, tableFiles, type Column, type Version } from "./repo.js";
import type { Store } from "./store.js";

export type ReadTableOptions = OpenOptions &
  Omit<ReadColumnsOptions, "longAsNumber"> & {
    /** Combine nearby concurrent Parquet reads, fetching up to this many extra bytes per gap. Off by default. */
    maxGapBytes?: number;
  };
export const rowCount = async (version: Version, table: string): Promise<number | undefined> =>
  (await tableFiles(version, table))?.reduce((n, f) => n + f.rows - (f.deleted?.size ?? 0), 0);

type Sink = { append(count: number, get: (column: number, row: number) => unknown): void };

// The scan still returns a residual predicate. Only use comparable bounds for pruning.
function predicate(field: Column, condition: Condition): ExprNode | undefined {
  const pos = { positionStart: 0, positionEnd: 0 };
  const expr = { ...pos, type: "identifier" as const, name: field.name };
  function literal(v: unknown): ExprNode | undefined {
    if (
      (field.type === "string" && typeof v === "string") ||
      (["int", "long", "double", "float"].includes(field.type) &&
        ((typeof v === "number" && Number.isFinite(v)) || typeof v === "bigint"))
    )
      return { ...pos, type: "literal", value: v };
  }
  if (typeof condition !== "object" || condition instanceof Date) {
    const right = literal(condition);
    return right && { ...pos, type: "binary", op: "=", left: expr, right };
  }
  if ("prefix" in condition) return;
  if ("in" in condition) {
    const values = condition.in.map(literal);
    if (values.every((v) => v !== undefined)) return { ...pos, type: "in valuelist", expr, values };
    return;
  }
  let result: ExprNode | undefined;
  const ops = { gt: ">", gte: ">=", lt: "<", lte: "<=" } as const;
  for (const k of Object.keys(ops) as (keyof typeof ops)[]) {
    const right = literal(condition[k]);
    if (!right || field.type === "string") continue;
    const part: ExprNode = { ...pos, type: "binary", op: ops[k], left: expr, right };
    result = result ? { ...pos, type: "binary", op: "AND", left: result, right: part } : part;
  }
  return result;
}

async function scan(
  store: Store,
  version: Version,
  table: string,
  options: ReadTableOptions,
  init: (fields: Column[], capacity: number) => Sink,
) {
  if (store !== version.store) throw new FdlError("use the store that opened this version");
  const {
    columns,
    where,
    rowStart = 0,
    rowEnd = Number.MAX_SAFE_INTEGER,
    maxGapBytes = 0,
  } = options;
  if (
    ![rowStart, rowEnd, maxGapBytes].every((n) => Number.isSafeInteger(n) && n >= 0) ||
    rowEnd < rowStart
  )
    throw new FdlError("invalid row range or maxGapBytes");
  const t = await openIceberg(version, table, options);
  if (!t) throw new FdlError("no table " + table);
  const byName = new Map(t.columns.map((c) => [c.name, c]));
  if (columns?.length && !columns.some((c) => byName.has(c)))
    throw new FdlError("no column " + columns.join(", ") + " in " + table);
  if (where && !byName.has(where[0])) throw new FdlError("no column " + where[0]);
  if (where) checkCondition(where[1]);
  const fields = columns?.length
    ? [...new Set(where ? [where[0], ...columns] : columns)].flatMap((k) => byName.get(k) ?? [])
    : t.columns;
  if (t.empty || rowEnd === rowStart) {
    init(fields, 0);
    return;
  }
  const needsRaw = (f: Column): boolean =>
    Boolean(
      (options.decimalAsString && f.type.startsWith("decimal")) ||
      (options.timestampAsMicros &&
        ["timestamp", "timestamptz", "timestamp_ns", "timestamptz_ns"].includes(f.type)) ||
      f.children?.some(needsRaw),
    );
  if (options.cache || fields.some(needsRaw)) {
    return fileScan(store, t, fields, options, init(fields, 0));
  }
  const { metadata, resolver } = t;
  const source = await icebergDataSource({ tableUrl: metadata.location, metadata, resolver });
  const filterIndex = fields.findIndex((f) => f.name === where?.[0]);
  // A range addresses live rows before filtering, so pruning would shift its offsets.
  const plan = source.prepareScan({
    columns: fields.map((f) => ({ field: f.id, purpose: "output", phase: 0, mode: "required" })),
    filter:
      where && !rowStart && options.rowEnd === undefined
        ? predicate(fields[filterIndex]!, where[1])
        : undefined,
    limit: options.rowEnd,
  });
  const output = init(
    fields,
    where ? 0 : Math.max(0, Math.min(rowEnd, source.numRows ?? 0, rowStart + 1000000) - rowStart),
  );
  const match = where && matches(where[1]);
  const signal = new AbortController().signal;
  // Bound concurrent row groups and keep manifest order even when reads finish out of order.
  const pending: Promise<() => void>[] = [];
  async function flush() {
    for (const emit of await Promise.all(pending.splice(0))) emit();
  }
  let pos = 0;
  for await (const batch of plan.batches({ signal })) {
    const n = selectedRowCount(batch.selection);
    const skip = Math.max(0, rowStart - pos);
    const count = Math.min(n, rowEnd - pos) - skip;
    pos += n;
    if (count <= 0) continue;
    const task = Promise.all(
      fields.map((_, columnIndex) => readBatchColumn({ batch, columnIndex, signal })),
    ).then((vectors) => () => {
      const get = (c: number, i: number) => {
        const v = vectors[c]!;
        return v.type === "values" ? v.values[i] : valueAt(v, i);
      };
      if (!match) return output.append(count, (c, i) => get(c, i + skip));
      const keep: number[] = [];
      for (let i = skip; i < skip + count; i++) if (match(get(filterIndex, i))) keep.push(i);
      output.append(keep.length, (c, i) => get(c, keep[i]!));
    });
    task.catch(() => {}); // observed in order at flush, even if a later batch is still loading
    pending.push(task);
    if (pending.length === 6) await flush();
    if (pos >= rowEnd) break;
  }
  await flush();
}

// Preserve raw logical types before JS number/Date conversion and caller-owned footer caches.
async function fileScan(
  store: Store,
  t: IcebergTable,
  fields: Column[],
  options: ReadTableOptions,
  output: Sink,
) {
  const columns = fields.map((f) => f.name);
  const { where, rowStart = 0, rowEnd = Number.MAX_SAFE_INTEGER } = options;
  let pos = 0;
  for (const file of await dataFiles(t)) {
    const live = file.rows - (file.deleted?.size ?? 0);
    if (pos >= rowEnd) break;
    if (pos + live > rowStart) {
      const physical = (n: number) => {
        let offset = Math.max(0, n);
        if (file.deleted)
          for (const p of [...file.deleted].sort((a, b) => a - b)) if (p < offset) offset++;
        return Math.min(offset, file.rows);
      };
      const range = {
        rowStart: physical(rowStart - pos),
        rowEnd: physical(Math.min(live, rowEnd - pos)),
      };
      const parquet = await openParquet(store, file, options);
      const rows = where
        ? await readWhere(parquet, where[0], where[1], columns, range)
        : await readRows(parquet, { columns, ...range });
      output.append(rows.length, (c, i) => rows[i]![columns[c]!]);
    }
    pos += live;
  }
}

/** Read projected rows in manifest order. Apply the live row range before where. */
export async function readTable<T = Record<string, unknown>>(
  store: Store,
  version: Version,
  table: string,
  options: ReadTableOptions = {},
): Promise<T[]> {
  const rows: T[] = [];
  await scan(store, version, table, options, (fields) => ({
    append(count, get) {
      for (let i = 0; i < count; i++) {
        const row: Record<string, unknown> = {};
        for (let c = 0; c < fields.length; c++) {
          const key = fields[c]!.name;
          const value = get(c, i);
          if (key === "__proto__") Object.defineProperty(row, key, { value, enumerable: true });
          else row[key] = value;
        }
        rows.push(row as T);
      }
    },
  }));
  return rows;
}

/** Read the same selection as readTable into one vector per column. */
export async function readTableColumns(
  store: Store,
  version: Version,
  table: string,
  options: ReadTableOptions & ReadColumnsOptions = {},
): Promise<Columns> {
  let output: ReturnType<typeof createColumns>;
  await scan(
    store,
    version,
    table,
    options,
    (fields, capacity) => (output = createColumns(fields, options, capacity)),
  );
  return output!.finish();
}
