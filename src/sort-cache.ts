import {
  readBatchColumn,
  selectedRowCount,
  valueAt,
  type AsyncBatch,
  type ExprNode,
  type PreparableDataSource,
  type SqlPrimitive,
  type Statement,
} from "squirreling";
import type { Metadata } from "./catalog.js";
import { FdlError } from "./repo.js";

export type SortOptions = {
  /** Retain one sort index per pinned reader. Zero disables it. */
  sortCacheBytes?: number;
};

type Index = {
  filter?: string;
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

type Schema = Pick<Metadata, "schemas" | "current-schema-id">;
type Filter = { field: number; key: string; matches: (v: SqlPrimitive) => boolean };

function resolveField(name: string, source: PreparableDataSource, metadata: Schema) {
  const field = source.schema.fields.find((f) => f.name === name);
  const kind = metadata.schemas
    .find((s) => s["schema-id"] === metadata["current-schema-id"])
    ?.fields.find((f) => f.id === field?.id)?.type;
  if (!field) return;
  return { field, kind };
}

// Only deterministic comparisons with compatible literals. Leave coercions, expressions
// and compound predicates to the regular engine.
function comparison(
  expr: ExprNode,
  source: PreparableDataSource,
  metadata: Schema,
): Filter | undefined {
  if (
    expr.type !== "binary" ||
    expr.left.type !== "identifier" ||
    expr.left.prefix ||
    expr.right.type !== "literal"
  )
    return;
  const name = expr.left.name;
  const column = resolveField(name, source, metadata);
  if (!column) return;
  const { field, kind } = column;
  const raw = expr.right.value;
  const value =
    kind === "string" && typeof raw === "string"
      ? raw
      : kind === "int" && typeof raw === "number" && Number.isSafeInteger(raw)
        ? raw
        : kind === "long" &&
            (typeof raw === "bigint" || (typeof raw === "number" && Number.isSafeInteger(raw)))
          ? BigInt(raw)
          : undefined;
  if (value === undefined) return;
  const { op } = expr;
  if (!["=", "==", "<>", "!=", "<", "<=", ">", ">="].includes(op)) return;
  return {
    field: field.id,
    key: JSON.stringify([field.id, op, typeof value, String(value)]),
    matches(v) {
      if (v == null) return false;
      if (
        (typeof v !== "number" && typeof v !== "bigint" && typeof v !== "string") ||
        typeof v !== typeof value
      )
        throw new FdlError("Unexpected comparison type");
      switch (op) {
        case "=":
        case "==":
          return v === value;
        case "!=":
        case "<>":
          return v !== value;
        case "<":
          return v < value;
        case "<=":
          return v <= value;
        case ">":
          return v > value;
        default:
          return v >= value;
      }
    },
  };
}

// Ordinals refer to the candidate stream, not the unpruned table. Replay the same
// request for ranking and gathering: changing the projection alone can enable
// Icebird's constant-file shortcut and change which rows are skipped. Icebird
// defers the actual column reads. The residual is checked once in build().
function candidates(source: PreparableDataSource, filter: ExprNode): PreparableDataSource {
  const fields = source.schema.fields;
  const positions = new Map(fields.map((f, i) => [f.id, i]));
  return {
    schema: source.schema,
    prepareScan({ columns }) {
      const slots = columns.map(({ field }) => {
        const i = positions.get(field);
        if (i === undefined) throw new FdlError("Unknown sort scan field");
        return i;
      });
      const scan = source.prepareScan({
        filter,
        columns: fields.map(({ id }) => ({
          field: id,
          phase: 0,
          purpose: "output",
          mode: "deferred",
        })),
      });
      return {
        schema: { fields: slots.map((i) => fields[i]) },
        properties: scan.properties,
        residual: scan.residual,
        async *batches(options) {
          for await (const batch of scan.batches(options)) {
            yield { selection: batch.selection, columns: slots.map((i) => batch.columns[i]) };
          }
        },
      };
    },
  };
}

// Keep logical scan ordinals, never batches, file handles or a previous signal.
async function build(
  source: PreparableDataSource,
  table: string,
  field: number,
  kind: string,
  count: number,
  budget: number,
  filter: Filter | undefined,
  signal?: AbortSignal,
): Promise<Index | undefined> {
  // Two permutations, validity and one key per row. Estimate string slots and payload separately.
  let remaining = budget - count * (kind === "string" ? 41 : 17);
  if (remaining < 0) return;
  // The number of candidates is unknown until Icebird prunes files and row groups.
  // Keep the full allocation for unfiltered sorts, which use every slot.
  const initial = filter ? 0 : count;
  let values =
    kind === "string"
      ? Array.from({ length: initial }, () => "")
      : kind === "long"
        ? new BigInt64Array(initial)
        : new Int32Array(initial);
  let valid = new Uint8Array(initial);
  let ordinals = new Uint32Array(initial);

  const fields = filter && filter.field !== field ? [field, filter.field] : [field];
  const scan = source.prepareScan({
    columns: fields.map((field) => ({ field, phase: 0, purpose: "output", mode: "required" })),
  });
  let base = 0,
    matched = 0,
    nonNull = 0;
  for await (const batch of scan.batches({ signal })) {
    signal?.throwIfAborted();
    const size = selectedRowCount(batch.selection);
    if (batch.selection.type !== "all") throw new FdlError("Unexpected selection in sort scan");
    if (base + size > count) throw new FdlError("Unexpected sort key row count");
    if (base + size > valid.length) {
      const capacity = Math.min(count, Math.max(base + size, Math.ceil(valid.length * 1.5)));
      const flags = new Uint8Array(capacity);
      flags.set(valid);
      valid = flags;
      const positions = new Uint32Array(capacity);
      positions.set(ordinals.subarray(0, matched));
      ordinals = positions;
      if (values instanceof BigInt64Array) {
        const keys = new BigInt64Array(capacity);
        keys.set(values);
        values = keys;
      } else if (values instanceof Int32Array) {
        const keys = new Int32Array(capacity);
        keys.set(values);
        values = keys;
      } else values.length = capacity;
    }
    const predicate = filter
      ? await readBatchColumn({ batch, columnIndex: fields.length - 1, signal })
      : undefined;
    const start = matched;
    for (let i = 0; i < size; i++) {
      if (filter && predicate && !filter.matches(valueAt(predicate, i))) continue;
      ordinals[matched++] = base + i;
    }
    const offset = base;
    base += size;
    if (start === matched) continue;
    const same = filter?.field === field;
    const selection =
      matched - start === size || same
        ? batch.selection
        : {
            type: "indices" as const,
            length: size,
            indices: ordinals.subarray(start, matched).map((row) => row - offset),
          };
    const keys = await readBatchColumn({ batch, columnIndex: 0, selection, signal });
    for (let i = start; i < matched; i++) {
      const n = ordinals[i];
      const key = valueAt(keys, same ? n - offset : i - start);
      if (key == null) continue;
      if (typeof key === "string" && Array.isArray(values)) {
        remaining -= 2 * key.length;
        if (remaining < 0) return;
        values[n] = key;
      } else if (typeof key === "bigint" && values instanceof BigInt64Array) values[n] = key;
      else if (typeof key === "number" && values instanceof Int32Array && (key | 0) === key)
        values[n] = key;
      else return;
      valid[n] = 1;
      nonNull++;
    }
  }
  signal?.throwIfAborted();
  if (!filter && base !== count) throw new FdlError("Unexpected sort key row count");
  const ascending = ordinals.subarray(0, matched);
  ascending.sort((a, b) => {
    if (!valid[a] || !valid[b]) return valid[b] - valid[a];
    return values[a] === values[b] ? 0 : values[a] < values[b] ? -1 : 1;
  });
  // Reverse runs, not rows: both directions break ties in scan order.
  const descending = new Uint32Array(matched);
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
    filter: filter?.key,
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
                throw new FdlError("Unexpected selection in sort scan");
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
  metadata: Schema,
  source: PreparableDataSource,
  signal?: AbortSignal,
) {
  if (
    !cache.bytes ||
    statement.type !== "select" ||
    statement.from?.type !== "table" ||
    statement.distinct ||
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
  const column = resolveField(name, source, metadata);
  if (!column) return;
  const { field, kind } = column;
  if (kind !== "int" && kind !== "long" && kind !== "string") return;
  const filter = statement.where ? comparison(statement.where, source, metadata) : undefined;
  if (statement.where && !filter) return;
  const stream = statement.where ? candidates(source, statement.where) : source;
  let index = cache.index;
  if (!index || index.table !== table || index.field !== field.id || index.filter !== filter?.key) {
    index = await build(stream, table, field.id, kind, count, cache.bytes, filter, signal);
    signal?.throwIfAborted();
    if (!index) return;
    cache.index = index;
  }
  const order = term.direction === "DESC" ? index.descending : index.ascending;
  const rows: number[] = [];
  for (let i = offset; i < Math.min(order.length, offset + limit); i++) {
    const rank = term.nulls === "LAST" ? i : (i + index.nonNull) % order.length;
    rows.push(order[rank]);
  }
  return {
    source: pageSource(stream, index, rows),
    query: { ...statement, where: undefined, orderBy: [], limit: undefined, offset: undefined },
  };
}
