// Read a version's Parquet files by range with hyparquet: the footer first (cached, since data
// files never change), then only the row groups whose min/max can hold the value asked for
import { decompress } from "fzstd";
import {
  type AsyncBuffer,
  type Compressors,
  type FileMetaData,
  parquetMetadata,
  parquetReadObjects,
} from "hyparquet";
import { hashParquetValue, readBloomFilter, sbbfContains } from "hyparquet/src/bloom.js";
import { exactDecimals } from "./decimal.js";
import { type Column, type DataFile, FdlError } from "./repo.js";
import type { Store } from "./store.js";

/** The most bytes one page may hold once decompressed. DuckDB's pages are far smaller */
const MAX_PAGE_BYTES = 256 * 1024 * 1024;

/**
 * DuckDB writes zstd by default. fzstd is plain JS, so it runs in Workers and browsers. A page
 * decompresses into the size its header gives, so a file cannot make it grow without bound
 */
export const compressors: Compressors = {
  ZSTD: (input, outputLength) => {
    if (!Number.isSafeInteger(outputLength) || outputLength < 0 || outputLength > MAX_PAGE_BYTES)
      throw new FdlError(`a page says it holds ${outputLength} bytes`);
    return decompress(input, new Uint8Array(outputLength));
  },
};

/** Called after every read, with the bytes read and the milliseconds spent waiting */
export type OnRead = (bytes: number, ms: number) => void;

/** A data file as hyparquet's AsyncBuffer */
export const asyncBuffer = (
  store: Store,
  key: string,
  byteLength: number,
  onRead?: OnRead,
): AsyncBuffer => ({
  byteLength,
  slice: async (start, end = byteLength) => {
    const t0 = Date.now();
    const body = await store.range(key, start, end - start);
    onRead?.(end - start, Date.now() - t0);
    return body;
  },
});

/**
 * Where footers are kept between requests; files never change. Keys name the store (its id), the
 * file's size and its key, so a cache can be shared between datasets when each store has an id
 */
export type FooterCache = {
  get: (key: string) => Promise<ArrayBuffer | undefined>;
  put: (key: string, footer: ArrayBuffer) => Promise<void>;
};

/** A FooterCache on a Cache API cache (caches.default in Workers, caches.open() in browsers) */
export const cacheApiFooterCache = (
  cache: Cache,
  base = "https://fdl.invalid/footer/",
): FooterCache => ({
  get: async (key) => (await cache.match(base + encodeURIComponent(key)))?.arrayBuffer(),
  put: (key, footer) =>
    cache.put(
      base + encodeURIComponent(key),
      new Response(footer, {
        headers: {
          "content-type": "application/octet-stream",
          "cache-control": "public, max-age=31536000, immutable",
        },
      }),
    ),
});

/** A FooterCache in memory, for one process or isolate */
export const memoryFooterCache = (): FooterCache => {
  const kept = new Map<string, ArrayBuffer>();
  return {
    get: async (key) => kept.get(key),
    put: async (key, footer) => void kept.set(key, footer),
  };
};

const MAGIC = 0x31524150; // "PAR1"

/** Whether footer can be the footer of a file of size bytes: it ends in PAR1 and its own length */
const isFooter = (footer: ArrayBuffer, size: number): boolean => {
  if (footer.byteLength < 8 || footer.byteLength > size) return false;
  const view = new DataView(footer);
  return (
    view.getUint32(footer.byteLength - 4, true) === MAGIC &&
    view.getUint32(footer.byteLength - 8, true) + 8 === footer.byteLength
  );
};

/** How much of the end of a file is read to find its footer. Most footers fit in one read */
const TAIL_BYTES = 64 * 1024;

/** The footer (metadata and the last 8 bytes), in one read when it fits in TAIL_BYTES, else two */
const readFooter = async (file: AsyncBuffer): Promise<ArrayBuffer> => {
  const size = file.byteLength;
  const tailLength = Math.min(size, TAIL_BYTES);
  const tail = await file.slice(size - tailLength, size);
  const view = new DataView(tail);
  if (tail.byteLength < 8 || view.getUint32(tail.byteLength - 4, true) !== MAGIC)
    throw new Error("not a Parquet file (no PAR1 at the end)");
  const length = view.getUint32(tail.byteLength - 8, true) + 8;
  if (length > size) throw new Error("Parquet footer is longer than the file");
  return length <= tail.byteLength
    ? tail.slice(tail.byteLength - length)
    : file.slice(size - length, size);
};

/**
 * A table's column as one data file holds it: its name in the file (undefined when the file was
 * written before the column was added, so its rows hold null), and the conversion from the file's
 * values to the column as it is now (renamed or added struct fields, integers widened to long)
 */
export type FileColumn = {
  name: string;
  physical: string | undefined;
  convert: (value: unknown) => unknown;
};

export type ParquetFile = {
  key: string;
  file: AsyncBuffer;
  metadata: FileMetaData;
  /** The table's columns, in the manifest's order, when the DataFile gave them */
  columns?: FileColumn[];
  /** Positions of the deleted rows, when the DataFile has a delete file */
  deleted?: Set<number>;
};

export type OpenOptions = { cache?: FooterCache; onRead?: OnRead };

/** An element of the file's schema with its children */
type Node = { name: string; id?: number; children: Node[] };

/** The file's schema as a tree. schema[0] is the root */
const schemaTree = (metadata: FileMetaData): Node => {
  const build = (i: number): [Node, number] => {
    const s = metadata.schema[i]!;
    const node: Node = {
      name: s.name,
      ...(s.field_id !== undefined ? { id: s.field_id } : {}),
      children: [],
    };
    let next = i + 1;
    for (let n = 0; n < (s.num_children ?? 0); n++) {
      const [child, after] = build(next);
      node.children.push(child);
      next = after;
    }
    return [node, next];
  };
  return build(0)[0];
};

/** A direct child for a column: by field_id, or by name when the file has no field_ids */
const childFor = (node: Node, column: Column): Node | undefined =>
  node.children.find((n) => n.id === column.id) ??
  node.children.find((n) => n.id === undefined && n.name === column.name);

/**
 * The node of a list's element or a map's value: below the repeated group that Parquet puts
 * between them and the column
 */
const nestedFor = (node: Node, column: Column): Node | undefined =>
  node.children.flatMap((g) => g.children).find((n) => n.id === column.id) ??
  node.children
    .flatMap((g) => g.children)
    .find((n) => n.id === undefined && n.name === column.name);

/**
 * Converts a file's value of a column to the column as it is now. Struct fields are found by
 * field_id, so renamed fields take their new names and fields added later are null
 */
const converter = (column: Column, node: Node): ((value: unknown) => unknown) => {
  const children = column.children ?? [];
  if (column.type === "struct") {
    const fields = children.map((c) => {
      const n = childFor(node, c);
      return {
        name: c.name,
        physical: n?.name,
        convert: n && converter(c, n),
      };
    });
    return (value) =>
      value === null || typeof value !== "object"
        ? value
        : Object.fromEntries(
            fields.map((f) => [
              f.name,
              f.physical === undefined || !f.convert
                ? null
                : f.convert((value as Record<string, unknown>)[f.physical]),
            ]),
          );
  }
  if (column.type === "list") {
    const element = children[0] && nestedFor(node, children[0]);
    const convert = element && converter(children[0]!, element);
    return (value) => (convert && Array.isArray(value) ? value.map(convert) : value);
  }
  if (column.type === "map") {
    const valueColumn = children[1];
    const valueNode = valueColumn && nestedFor(node, valueColumn);
    const convert = valueNode && converter(valueColumn!, valueNode);
    return (value) =>
      convert && value !== null && typeof value === "object" && !Array.isArray(value)
        ? Object.fromEntries(Object.entries(value).map(([k, v]) => [k, convert(v)]))
        : value;
  }
  // A column widened from a narrower integer type keeps numbers in the files written before
  if (column.type === "long") return (v) => (typeof v === "number" ? BigInt(v) : v);
  return (v) => v;
};

/** Finds each column of the table in the file by field_id (by name when the file has none) */
const fileColumns = (metadata: FileMetaData, columns: Column[]): FileColumn[] => {
  const root = schemaTree(metadata);
  return columns.map((c) => {
    const node = childFor(root, c);
    return {
      name: c.name,
      physical: node?.name,
      convert: node ? converter(c, node) : (v) => v,
    };
  });
};

const deletedPositions = async (
  store: Store,
  deletes: NonNullable<DataFile["deletes"]>,
  options: OpenOptions,
): Promise<Set<number>> => {
  const parquet = await openParquet(store, deletes, options);
  const rows = await readRows<{ pos: number | bigint }>(parquet, { columns: ["pos"] });
  return new Set(rows.map((r) => Number(r.pos)));
};

/**
 * Opens a data file: reads its footer, from the cache when it is there, and the positions in its
 * delete file when it has one
 */
export const openParquet = async (
  store: Store,
  { key, bytes, deletes, columns }: DataFile,
  options: OpenOptions = {},
): Promise<ParquetFile> => {
  const { cache, onRead } = options;
  const file = asyncBuffer(store, key, bytes, onRead);
  const cacheKey = `${store.id ?? ""}\n${bytes}\n${key}`;
  const footer = async () => {
    // The cache only saves reads: when it fails, or holds what cannot be this file's footer, the
    // footer is read from the file
    const hit = await cache?.get(cacheKey).catch(() => undefined);
    if (hit && isFooter(hit, bytes)) return hit;
    const read = await readFooter(file);
    await cache?.put(cacheKey, read).catch(() => {});
    return read;
  };
  const [metadata, deleted] = await Promise.all([
    footer().then(parquetMetadata),
    deletes ? deletedPositions(store, deletes, options) : undefined,
  ]);
  return {
    key,
    file,
    metadata,
    ...(columns ? { columns: fileColumns(metadata, columns) } : {}),
    ...(deleted ? { deleted } : {}),
  };
};

export type RowRange = { rowStart: number; rowEnd: number };
/** A value to compare a column with. A Date compares with dates and timestamps */
type Value = string | number | bigint | boolean | Date;

/**
 * What readWhere matches a column against: a value (=), `{ in: [...] }` (IN), bounds such as
 * `{ gte: a, lte: b }` (>=, >, <=, <, BETWEEN) or `{ prefix: "xxx" }` (LIKE 'xxx%')
 */
export type Condition =
  | Value
  | { in: readonly Value[] }
  | { gt?: Value; gte?: Value; lt?: Value; lte?: Value }
  | { prefix: string };

/** A top-level leaf column: its index in a row group's columns and its schema element */
const leafColumn = (metadata: FileMetaData, column: string) => {
  let leaf = 0;
  let i = 1;
  while (i < metadata.schema.length) {
    const s = metadata.schema[i]!;
    if (!s.num_children) {
      if (s.name === column) return { index: leaf, element: s };
      leaf++;
      i++;
      continue;
    }
    if (s.name === column) throw new Error(`${column} is not a leaf column`);
    // Skip the group's subtree, counting its leaves
    let pending = s.num_children;
    i++;
    while (pending > 0) {
      const child = metadata.schema[i++]!.num_children ?? 0;
      if (child === 0) leaf++;
      pending += child - 1;
    }
  }
  throw new Error(`no column ${column}`);
};

// A UTF-16 code unit, shifted so that units compare in code point order: surrogates (U+10000
// and above) after U+E000-U+FFFF
const unit = (s: string, i: number) => {
  const u = s.charCodeAt(i);
  return u >= 0xe000 ? u - 0x800 : u >= 0xd800 ? u + 0x2000 : u;
};

/** Dates compare by their time */
const plain = (v: Value) => (v instanceof Date ? v.getTime() : v);

// Strings compare in code point order, which is UTF-8 byte order, the order of Parquet's
// statistics. JavaScript's < compares UTF-16 code units, which differs past U+FFFF
const atMost = (a: Value, b: Value): boolean => {
  if (typeof a !== "string" || typeof b !== "string") return plain(a) <= plain(b);
  for (let i = 0; i < Math.min(a.length, b.length); i++) {
    const d = unit(a, i) - unit(b, i);
    if (d !== 0) return d < 0;
  }
  return a.length <= b.length;
};

const within = (value: Value, min: unknown, max: unknown) =>
  (min === undefined || min === null || atMost(min as Value, value)) &&
  (max === undefined || max === null || atMost(value, max as Value));

/** Whether a condition is a single value (a Date is one) rather than an object of bounds */
const isValue = (condition: Condition): condition is Value =>
  typeof condition !== "object" || condition instanceof Date;

const known = (v: unknown): v is Value => v !== undefined && v !== null;
const below = (a: Value, b: Value) => !atMost(b, a);

/**
 * Whether values between min and max can match the condition. A bound the statistics lack
 * (undefined or null) can hold anything
 */
const mayHold = (condition: Condition, min: unknown, max: unknown): boolean => {
  if (isValue(condition)) return within(condition, min, max);
  if ("in" in condition) return condition.in.some((v) => within(v, min, max));
  if ("prefix" in condition) {
    // The strings with a prefix sort together, from the prefix itself on
    const p = condition.prefix;
    return (
      (!known(max) || atMost(p, max)) &&
      (!known(min) || atMost(min, p) || (typeof min === "string" && min.startsWith(p)))
    );
  }
  const { gt, gte, lt, lte } = condition;
  return (
    (gt === undefined || !known(max) || below(gt, max)) &&
    (gte === undefined || !known(max) || atMost(gte, max)) &&
    (lt === undefined || !known(min) || below(min, lt)) &&
    (lte === undefined || !known(min) || atMost(min, lte))
  );
};

const BOUNDS = new Set(["gt", "gte", "lt", "lte"]);

/** Throws on a condition whose keys do not form one of the shapes of Condition */
const checkCondition = (condition: Condition): void => {
  if (isValue(condition)) return;
  if (condition === null || Array.isArray(condition))
    throw new Error("a condition is a value or an object such as { in: [...] }");
  const keys = Object.keys(condition);
  const ok =
    (keys.length === 1 && (keys[0] === "in" || keys[0] === "prefix")) ||
    keys.every((k) => BOUNDS.has(k));
  if (!ok) throw new Error(`a condition takes in, prefix, or gt/gte/lt/lte: ${keys.join(", ")}`);
};

const INTEGER = /^(0|-?[1-9]\d*)$/;
const DAY = /^\d{4}-\d\d-\d\d$/;
const INSTANT = /^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3})(\d{3})Z?$/;

/**
 * A bound of the manifest as the value rows hold, or undefined when the type or the way the bound
 * is written is not one known here, so that the file is read. A timestamp widens to the millisecond
 * that a Date holds: down for a lower bound, up for an upper one
 */
const boundValue = (type: string, text: string | undefined, upper: boolean): Value | undefined => {
  if (text === undefined) return undefined;
  if (type === "string") return text;
  if (type === "int" || type === "long") return INTEGER.test(text) ? BigInt(text) : undefined;
  if (type === "float" || type === "double") {
    const n = text.trim() === "" ? Number.NaN : Number(text);
    return Number.isFinite(n) ? n : undefined;
  }
  if (type === "date") return DAY.test(text) ? new Date(`${text}T00:00:00Z`) : undefined;
  if (type !== "timestamp" && type !== "timestamptz") return undefined;
  const [, millis, micros] = INSTANT.exec(text) ?? [];
  if (millis === undefined) return undefined;
  const time = Date.parse(`${millis}Z`) + (upper && micros !== "000" ? 1 : 0);
  return Number.isNaN(time) ? undefined : new Date(time);
};

/** What a value compares with: a number with a bigint, a string with a string, a Date with a Date */
const kind = (v: Value) =>
  v instanceof Date ? "date" : typeof v === "bigint" ? "number" : typeof v;

const valuesOf = (condition: Condition): Value[] =>
  isValue(condition)
    ? [condition]
    : "in" in condition
      ? [...condition.in]
      : "prefix" in condition
        ? [condition.prefix]
        : [condition.gt, condition.gte, condition.lt, condition.lte].filter(known);

/**
 * The data files whose least and greatest value of a column can match the condition, as where of
 * readTable matches rows. A file is kept when the manifest gives no bounds for the column, when the
 * column's type is not one whose bounds are compared here (decimal, boolean, time and nested
 * types), or when the condition's values are not of the column's type
 */
export const filesFor = (files: DataFile[], column: string, condition: Condition): DataFile[] => {
  checkCondition(condition);
  const values = valuesOf(condition);
  return files.filter((file) => {
    const found = file.columns?.find((c) => c.name === column);
    if (!found) return true;
    const min = boundValue(found.type, file.lower?.[found.id], false);
    const max = boundValue(found.type, file.upper?.[found.id], true);
    const comparable = (bound: Value | undefined) =>
      bound === undefined || values.every((v) => kind(v) === kind(bound));
    return !comparable(min) || !comparable(max) || mayHold(condition, min, max);
  });
};

/** Whether a row's value matches the condition. Null matches nothing */
const matches =
  (condition: Condition) =>
  (v: unknown): boolean => {
    if (!known(v)) return false;
    if (isValue(condition)) return same(v, condition);
    if ("in" in condition) return condition.in.some((c) => same(v, c));
    if ("prefix" in condition) return typeof v === "string" && v.startsWith(condition.prefix);
    return mayHold(condition, v, v);
  };

type Group = RowRange & { index: number };

/** The row groups whose min/max for column can match the condition. Groups without statistics are kept */
const groupsFor = (metadata: FileMetaData, column: string, condition: Condition): Group[] => {
  checkCondition(condition);
  const { index, element } = leafColumn(metadata, column);
  // The deprecated min and max of byte arrays compare signed bytes, not code points
  const legacy = element.type !== "BYTE_ARRAY" && element.type !== "FIXED_LEN_BYTE_ARRAY";
  const starts = metadata.row_groups.reduce<number[]>(
    (s, g) => [...s, s.at(-1)! + Number(g.num_rows)],
    [0],
  );
  return metadata.row_groups.flatMap((group, i) => {
    const stats = group.columns[index]?.meta_data?.statistics;
    const min = stats?.min_value ?? (legacy ? stats?.min : undefined);
    const max = stats?.max_value ?? (legacy ? stats?.max : undefined);
    return mayHold(condition, min, max)
      ? [{ index: i, rowStart: starts[i]!, rowEnd: starts[i + 1]! }]
      : [];
  });
};

/** Row ranges with adjacent ones merged into one */
const merged = (ranges: RowRange[]): RowRange[] =>
  ranges.reduce<RowRange[]>((out, { rowStart, rowEnd }) => {
    const last = out.at(-1);
    return last?.rowEnd === rowStart
      ? [...out.slice(0, -1), { rowStart: last.rowStart, rowEnd }]
      : [...out, { rowStart, rowEnd }];
  }, []);

/**
 * The rows of the row groups whose min/max for column can match the condition. Row groups
 * without statistics are kept. Adjacent row groups are merged into one range
 */
export const rowRangesFor = (
  metadata: FileMetaData,
  column: string,
  condition: Condition,
): RowRange[] => merged(groupsFor(metadata, column, condition));

/** The values an equality condition (= or IN) asks for */
const equalTo = (condition: Condition): readonly Value[] | undefined =>
  isValue(condition) ? [condition] : "in" in condition ? condition.in : undefined;

/** Bloom filters closer together than this are read in one request */
const GAP = 64 * 1024;

type Span = { start: number; end: number };

/** Byte spans sorted and joined where the gap between them is at most GAP */
const coalesced = (spans: Span[]): Span[] =>
  [...spans]
    .sort((a, b) => a.start - b.start)
    .reduce<Span[]>((out, s) => {
      const last = out.at(-1);
      return last && s.start - last.end <= GAP
        ? [...out.slice(0, -1), { start: last.start, end: Math.max(last.end, s.end) }]
        : [...out, s];
    }, []);

/**
 * Leaves out the row groups whose bloom filter for column holds none of the values. A bloom
 * filter can only tell that a value is absent, so groups without one, and values it cannot hash
 * for the column's type, keep every group. DuckDB writes bloom filters for dictionary-encoded
 * columns, next to each other before the footer, so they are usually one read
 */
const bloomFiltered = async (
  { file, metadata }: ParquetFile,
  column: string,
  values: readonly Value[],
  groups: Group[],
): Promise<Group[]> => {
  const { index, element } = leafColumn(metadata, column);
  // -0 equals 0 but hashes differently, so look for both
  const hashes = values
    .flatMap((v) => (v === 0 ? [0, -0] : [v]))
    .map((v) => hashParquetValue(v, element));
  if (hashes.some((h) => h === undefined)) return groups;
  const spans = groups.flatMap((g) => {
    const meta = metadata.row_groups[g.index]!.columns[index]?.meta_data;
    const offset = meta?.bloom_filter_offset;
    const length = meta?.bloom_filter_length;
    return offset !== undefined && length
      ? [{ group: g.index, start: Number(offset), end: Number(offset) + length }]
      : [];
  });
  if (spans.length === 0) return groups;
  const reads = await Promise.all(
    coalesced(spans).map(async (r) => ({
      ...r,
      view: new DataView(await file.slice(r.start, r.end)),
    })),
  );
  const absent = new Set(
    spans.flatMap(({ group, start, end }) => {
      const read = reads.find((r) => r.start <= start && end <= r.end)!;
      // A bloom filter only saves reads: one that cannot be parsed keeps its group
      let bloom: ReturnType<typeof readBloomFilter>;
      try {
        bloom = readBloomFilter({ view: read.view, offset: start - read.start });
      } catch {
        return [];
      }
      return bloom && hashes.every((h) => !sbbfContains(bloom.blocks, h!)) ? [group] : [];
    }),
  );
  return groups.filter((g) => !absent.has(g.index));
};

/**
 * Reads the rows given (all of them by default), the columns given (all by default), leaving out
 * deleted rows. With the table's columns, columns are found by field_id, so a renamed column is
 * read under its new name, a dropped one is left out, and one added after the file was written
 * holds null. Without them, columns the file lacks are left out. Set decimalAsString to return
 * decimal values as exact fixed-point strings, including in nested fields.
 */
export const readRows = async <T = Record<string, unknown>>(
  { file, metadata, columns: table, deleted }: ParquetFile,
  {
    columns,
    decimalAsString,
    ...range
  }: Partial<RowRange> & { columns?: string[]; decimalAsString?: boolean } = {},
): Promise<T[]> => {
  const start = range.rowStart ?? 0;
  const exact = decimalAsString ? exactDecimals(metadata) : undefined;
  const input = {
    file,
    metadata,
    compressors,
    ...range,
    ...(exact ? { metadata: exact.metadata, utf8: false } : {}),
  };
  const keep = <R>(rows: R[]) => {
    const kept = deleted ? rows.filter((_, i) => !deleted.has(start + i)) : rows;
    if (exact?.convert) kept.forEach(exact.convert);
    return kept;
  };
  if (!table) {
    const names = new Set(metadata.schema.slice(1).map((s) => s.name));
    const rows = await parquetReadObjects({
      ...input,
      // Columns the file lacks are left out, so a reader can ask for a column added later
      ...(columns ? { columns: columns.filter((c) => names.has(c)) } : {}),
    });
    return keep(rows) as T[];
  }
  // Columns the table lacks are left out, so a reader can ask for a column added later
  const wanted = columns ? columns.flatMap((name) => table.filter((t) => t.name === name)) : table;
  const physical = wanted.flatMap((c) => (c.physical === undefined ? [] : [c.physical]));
  const rows =
    physical.length > 0
      ? await parquetReadObjects({ ...input, columns: physical })
      : Array.from(
          {
            length: Math.max(
              0,
              Math.min(range.rowEnd ?? Infinity, Number(metadata.num_rows)) - start,
            ),
          },
          (): Record<string, unknown> => ({}),
        );
  return keep(rows).map((row) =>
    Object.fromEntries(
      wanted.map((c) => [c.name, c.physical === undefined ? null : c.convert(row[c.physical])]),
    ),
  ) as T[];
};

// INT64 columns come back as bigint; let 5 and 5n match. == compares a bigint with a number
// by value, and unlike BigInt() it does not throw for 1.5
const same = (a: unknown, b: Value): boolean =>
  a === b ||
  (a instanceof Date && b instanceof Date && a.getTime() === b.getTime()) ||
  ((typeof a === "bigint" || typeof b === "bigint") &&
    (typeof a === "bigint" || typeof a === "number") &&
    (typeof b === "bigint" || typeof b === "number") &&
    // oxlint-disable-next-line eqeqeq
    a == b);

/**
 * The rows where column matches the condition: a value, `{ in: [...] }`, bounds such as
 * `{ gte: a, lt: b }`, or `{ prefix: "xxx" }`. Reads only the row groups whose min/max can match,
 * and for = and IN, when more than one row group is left, also leaves out those whose bloom
 * filter holds none of the values. Then drops the other rows. Strings compare in code point
 * order, as Parquet's statistics do. Works best on files sorted by column
 */
export const readWhere = async <T = Record<string, unknown>>(
  parquet: ParquetFile,
  column: string,
  condition: Condition,
  columns?: string[],
): Promise<T[]> => {
  const c = parquet.columns?.find((t) => t.name === column);
  if (parquet.columns && !c) throw new Error(`no column ${column}`);
  checkCondition(condition);
  const match = matches(condition);
  const physical = c ? c.physical : column;
  // A column added after the file was written is null in every row, and null matches nothing
  if (physical === undefined) return [];
  const ranges = await (async () => {
    const groups = groupsFor(parquet.metadata, physical, condition);
    const values = equalTo(condition);
    return merged(
      values && groups.length > 1 ? await bloomFiltered(parquet, physical, values, groups) : groups,
    );
  })();
  const wanted = columns && [column, ...columns.filter((c) => c !== column)];
  const rows = await Promise.all(
    ranges.map((r) =>
      readRows<Record<string, unknown>>(parquet, { ...r, ...(wanted ? { columns: wanted } : {}) }),
    ),
  );
  return rows.flat().filter((row) => match(row[column])) as T[];
};
