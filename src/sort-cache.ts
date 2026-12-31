import {
  readBatchColumn,
  selectedRowCount,
  valueAt,
  type AsyncBatch,
  type PreparableDataSource,
  type SqlPrimitive,
  type Statement,
} from "squirreling";
import type { Metadata } from "./catalog.js";
import { FdlError } from "./repo.js";

export type SortOptions = {
  /** Retain one unfiltered sort index per pinned reader. Zero disables it. */
  sortCacheBytes?: number;
};

type Index = {
  table: string;
  field: number;
  value: (row: number) => SqlPrimitive;
  ascending: Uint32Array;
  descending: Uint32Array;
  nonNull: number;
};

type Cache = { bytes: number; index?: Index };

export function sortCache(bytes = 0): Cache {
  if (!Number.isSafeInteger(bytes) || bytes < 0) throw new FdlError("Invalid sortCacheBytes");
  return { bytes };
}

// Keep logical scan ordinals, never batches, file handles or a previous signal.
async function build(
  source: PreparableDataSource,
  table: string,
  field: number,
  kind: string,
  count: number,
  budget: number,
  signal?: AbortSignal,
): Promise<Index | undefined> {
  // Two permutations, validity and one key per row. Estimate string slots and payload separately.
  let remaining = budget - count * (kind === "string" ? 41 : 17);
  if (remaining < 0) return;
  const strings = kind === "string" ? Array.from({ length: count }, () => "") : undefined;
  const values = strings ?? (kind === "long" ? new BigInt64Array(count) : new Int32Array(count));
  const valid = new Uint8Array(count);
  const scan = source.prepareScan({
    columns: [{ field, phase: 0, purpose: "output", mode: "required" }],
  });
  let n = 0,
    nonNull = 0;
  for await (const batch of scan.batches({ signal })) {
    signal?.throwIfAborted();
    const keys = await readBatchColumn({ batch, columnIndex: 0, signal });
    for (let i = 0; i < keys.length; i++, n++) {
      const key = valueAt(keys, i);
      if (key == null) continue;
      if (typeof key === "string" && strings) {
        remaining -= 2 * key.length;
        if (remaining < 0) return;
        strings[n] = key;
      } else if (typeof key === "bigint" && values instanceof BigInt64Array) values[n] = key;
      else if (typeof key === "number" && values instanceof Int32Array && (key | 0) === key)
        values[n] = key;
      else return;
      valid[n] = 1;
      nonNull++;
    }
  }
  signal?.throwIfAborted();
  if (n !== count) throw new FdlError("Unexpected sort key row count");
  const ascending = new Uint32Array(count);
  for (let i = 0; i < count; i++) ascending[i] = i;
  ascending.sort((a, b) => {
    if (!valid[a] || !valid[b]) return valid[b] - valid[a];
    return values[a] === values[b] ? 0 : values[a] < values[b] ? -1 : 1;
  });
  // Reverse runs, not rows: both directions break ties in scan order.
  const descending = new Uint32Array(count);
  for (let start = 0; start < nonNull;) {
    let end = start + 1;
    while (end < nonNull && values[ascending[start]] === values[ascending[end]]) end++;
    for (let i = start; i < end; i++) descending[nonNull - end + i - start] = ascending[i];
    start = end;
  }
  descending.set(ascending.subarray(nonNull), nonNull);
  return {
    table,
    field,
    ascending,
    descending,
    nonNull,
    value: (row) => (valid[row] ? values[row] : null),
  };
}

// Gather only this page. Read each batch in physical order and scatter back to rank order.
function pageSource(
  source: PreparableDataSource,
  index: Index,
  rows: number[],
): PreparableDataSource {
  return {
    schema: source.schema,
    numRows: rows.length,
    prepareScan({ columns }) {
      const scan = source.prepareScan({ columns });
      return {
        schema: scan.schema,
        properties: { exactRows: rows.length },
        residual: {},
        async *batches({ signal } = {}): AsyncGenerator<AsyncBatch> {
          signal?.throwIfAborted();
          if (!rows.length) return;
          const output = columns.map(() =>
            Array.from({ length: rows.length }, (): SqlPrimitive => null),
          );
          const positions = rows.map((_, i) => i).sort((a, b) => rows[a] - rows[b]);
          let base = 0,
            next = 0;
          for await (const batch of scan.batches({ signal })) {
            signal?.throwIfAborted();
            const size = selectedRowCount(batch.selection);
            const start = next;
            while (next < rows.length && rows[positions[next]] < base + size) next++;
            if (next > start) {
              if (batch.selection.type !== "all")
                throw new FdlError("Unexpected selection in unfiltered scan");
              const targets = positions.slice(start, next);
              const indices = Uint32Array.from(targets, (p) => rows[p] - base);
              const selection = { type: "indices" as const, indices, length: size };
              await Promise.all(
                columns.map(async (d, columnIndex) => {
                  const vector =
                    d.field === index.field
                      ? undefined
                      : await readBatchColumn({ batch, columnIndex, selection, signal });
                  for (const [i, p] of targets.entries())
                    output[columnIndex][p] = vector ? valueAt(vector, i) : index.value(rows[p]);
                }),
              );
            }
            if (next === rows.length) break;
            base += size;
          }
          signal?.throwIfAborted();
          if (next !== rows.length) throw new FdlError("Missing ranked rows");
          yield {
            selection: { type: "all", length: rows.length },
            columns: output.map((values) => ({ type: "values", values, length: rows.length })),
          };
        },
      };
    },
  };
}

export async function rankedPage(
  cache: Cache,
  statement: Statement,
  table: string,
  metadata: Pick<Metadata, "schemas" | "current-schema-id">,
  source: PreparableDataSource,
  signal?: AbortSignal,
) {
  if (
    !cache.bytes ||
    statement.type !== "select" ||
    statement.from?.type !== "table" ||
    statement.distinct ||
    statement.where ||
    statement.joins.length ||
    statement.groupBy.length ||
    statement.having ||
    statement.orderBy.length !== 1 ||
    !statement.columns.every(
      (c) =>
        c.type === "star" || (c.type === "derived" && !c.alias && c.expr.type === "identifier"),
    )
  )
    return;
  const { limit, offset = 0 } = statement;
  const [term] = statement.orderBy;
  const count = source.numRows;
  if (
    limit === undefined ||
    limit < 1 ||
    limit > 4096 ||
    !Number.isSafeInteger(limit) ||
    !Number.isSafeInteger(offset) ||
    offset < 0 ||
    !count ||
    !Number.isSafeInteger(count) ||
    count > 0xffffffff ||
    term.expr.type !== "identifier" ||
    term.expr.prefix
  )
    return;
  const name = term.expr.name;
  const field = source.schema.fields.find((f) => f.name === name);
  const kind = metadata.schemas
    .find((s) => s["schema-id"] === metadata["current-schema-id"])
    ?.fields.find((f) => f.id === field?.id)?.type;
  if (!field || (kind !== "int" && kind !== "long" && kind !== "string")) return;
  let index = cache.index;
  if (!index || index.table !== table || index.field !== field.id) {
    index = await build(source, table, field.id, kind, count, cache.bytes, signal);
    signal?.throwIfAborted();
    if (!index) return;
    cache.index = index;
  }
  const order = term.direction === "DESC" ? index.descending : index.ascending;
  const rows: number[] = [];
  for (let i = offset; i < Math.min(count, offset + limit); i++) {
    const rank = term.nulls === "LAST" ? i : (i + index.nonNull) % count;
    rows.push(order[rank]);
  }
  return {
    source: pageSource(source, index, rows),
    query: { ...statement, orderBy: [], limit: undefined, offset: undefined },
  };
}
