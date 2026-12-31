import {
  collect,
  readBatchColumn,
  rowsToBatches,
  selectedRowCount,
  valueAt,
  type ColumnVector,
  type NumericArray,
  type QueryResults,
  type SqlPrimitive,
} from "squirreling";

/** A zero in valid marks a null in a numeric vector. Ordinary arrays contain nulls directly. */
export type ColumnData = { values: NumericArray | SqlPrimitive[]; valid?: Uint8Array };
export type Columns = { rows: number; columns: Record<string, ColumnData> };

export interface SqlResult {
  readonly columns: readonly string[];
  toArray(): Promise<Record<string, SqlPrimitive>[]>;
  toColumns(): Promise<Columns>;
  batches(): AsyncIterable<Columns>;
}

type Chunk = { rows: number; vectors: ColumnVector[] };

// Read only the selected rows. Some plans, e.g. GROUP BY, expose a row stream instead.
async function* chunks(result: QueryResults, ahead = 1): AsyncGenerator<Chunk> {
  const { signal } = result;
  signal?.throwIfAborted();
  const source = result.batches
    ? result.batches(ahead > 1 ? { materialize: true } : undefined)
    : rowsToBatches(result.rows(), result.columns, { signal });
  // Leave streamed results demand-driven. For a full collection, overlap
  // deferred column reads from a bounded number of batches in source order.
  type Outcome = { chunk: Chunk } | { error: unknown };
  const pending: Promise<Outcome>[] = [];
  async function take() {
    const outcome = await pending.shift();
    if (!outcome) throw new Error("Missing pending batch");
    if ("error" in outcome) throw outcome.error;
    signal?.throwIfAborted();
    return outcome.chunk;
  }
  for await (const batch of source) {
    signal?.throwIfAborted();
    const rows = selectedRowCount(batch.selection);
    if (!rows) continue;
    const read = Promise.all(
      result.columns.map((_, columnIndex) => readBatchColumn({ batch, columnIndex, signal })),
    ).then(
      (vectors) => ({ chunk: { rows, vectors } }),
      (error: unknown) => ({ error }),
    );
    pending.push(read);
    if (pending.length >= ahead) yield await take();
  }
  while (pending.length) yield await take();
}

// Infer storage from the whole result, since a leading batch may contain only nulls.
// Never coerce mixed types or wrap a bigint outside the signed 64-bit range.
function storage(vectors: ColumnVector[], rows: number): ColumnData["values"] {
  let type: "number" | "bigint" | undefined;
  for (const vector of vectors) {
    for (let i = 0; i < vector.length; i++) {
      const value = valueAt(vector, i);
      if (value == null) continue;
      if (typeof value !== "number" && typeof value !== "bigint") return [];
      if (typeof value === "bigint" && BigInt.asIntN(64, value) !== value) return [];
      if (type && type !== typeof value) return [];
      type = typeof value === "number" ? "number" : "bigint";
    }
  }
  return type === "number"
    ? new Float64Array(rows)
    : type === "bigint"
      ? new BigInt64Array(rows)
      : [];
}

function allocateLike(values: NumericArray, rows: number): NumericArray {
  if (values instanceof BigInt64Array) return new BigInt64Array(rows);
  if (values instanceof BigUint64Array) return new BigUint64Array(rows);
  if (values instanceof Int8Array) return new Int8Array(rows);
  if (values instanceof Uint8ClampedArray) return new Uint8ClampedArray(rows);
  if (values instanceof Uint8Array) return new Uint8Array(rows);
  if (values instanceof Int16Array) return new Int16Array(rows);
  if (values instanceof Uint16Array) return new Uint16Array(rows);
  if (values instanceof Int32Array) return new Int32Array(rows);
  if (values instanceof Uint32Array) return new Uint32Array(rows);
  if (values instanceof Float32Array) return new Float32Array(rows);
  if (values instanceof Float64Array) return new Float64Array(rows);
  throw new Error("Unsupported numeric array");
}

function column(vectors: ColumnVector[], rows: number): ColumnData {
  const first = vectors[0];
  // Keep the physical element type on native scans, even across row groups.
  if (
    first?.type === "typed" &&
    vectors.every(
      (v): v is Extract<ColumnVector, { type: "typed" }> =>
        v.type === "typed" && v.values.constructor === first.values.constructor,
    )
  ) {
    const values = allocateLike(first.values, rows);
    let valid: Uint8Array | undefined;
    let offset = 0;
    for (const vector of vectors) {
      const part = vector.values.subarray(0, vector.length);
      new Uint8Array(values.buffer, offset * values.BYTES_PER_ELEMENT, part.byteLength).set(
        new Uint8Array(part.buffer, part.byteOffset, part.byteLength),
      );
      if (vector.validity) {
        valid ??= new Uint8Array(rows).fill(1);
        valid.set(vector.validity.subarray(0, vector.length), offset);
      }
      offset += vector.length;
    }
    return valid ? { values, valid } : { values };
  }
  const values = storage(vectors, rows);
  let valid: Uint8Array | undefined;
  let offset = 0;
  for (const vector of vectors) {
    for (let i = 0; i < vector.length; i++, offset++) {
      const value = valueAt(vector, i);
      if (Array.isArray(values)) values[offset] = value;
      else if (value == null) {
        valid ??= new Uint8Array(rows).fill(1);
        valid[offset] = 0;
      } else if (values instanceof BigInt64Array && typeof value === "bigint")
        values[offset] = value;
      else if (values instanceof Float64Array && typeof value === "number") values[offset] = value;
      else throw new Error("Unexpected column value");
    }
  }
  return valid ? { values, valid } : { values };
}

function materialize(names: readonly string[], parts: Chunk[]): Columns {
  const rows = parts.reduce((n, part) => n + part.rows, 0);
  return {
    rows,
    columns: Object.fromEntries(
      names.map((name, i) => [
        name,
        column(
          parts.map((p) => {
            const vector = p.vectors[i];
            if (!vector) throw new Error("Missing vector for " + name);
            return vector;
          }),
          rows,
        ),
      ]),
    ),
  };
}

/** A result owns one execution. Re-run the query to consume it a second time. */
export function wrapResult(result: QueryResults): SqlResult {
  const columns = Object.freeze([...result.columns]);
  if (new Set(columns).size !== columns.length || columns.includes("__proto__")) {
    throw new Error("Use unique SQL column aliases and avoid __proto__");
  }
  let consumed = false;
  function start() {
    if (consumed) throw new Error("SQL result already consumed");
    consumed = true;
  }
  return {
    columns,
    async toArray() {
      start();
      return collect(result);
    },
    async toColumns() {
      start();
      const parts: Chunk[] = [];
      for await (const part of chunks(result, 6)) parts.push(part);
      return materialize(columns, parts);
    },
    async *batches() {
      start();
      for await (const part of chunks(result)) yield materialize(columns, [part]);
    },
  };
}
