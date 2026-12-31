import { icebergManifests, type restCatalogLoadTable, type urlResolver } from "icebird";
import { splitManifestEntries } from "icebird/src/manifest.js";
import { fetchDeleteMaps } from "icebird/src/fetch.js";
import { applicablePositionDeletes } from "icebird/src/delete.js";
import {
  parquetMetadataAsync,
  parquetReadObjects,
  parquetSchema,
  type SchemaElement,
} from "hyparquet";
import { compressors } from "hyparquet-compressors";
import { asyncRow, type AsyncDataSource, type SqlPrimitive } from "squirreling";
import { FdlError } from "./repo.js";
import { unscaled } from "./decimal.js";
import { manifestLimits, mayMatch, statisticLimits } from "./prune.js";

type Metadata = Awaited<ReturnType<typeof restCatalogLoadTable>>["metadata"];
type Resolver = ReturnType<typeof urlResolver>;
type Field = Metadata["schemas"][number]["fields"][number];

const parsers = {
  timestampFromMilliseconds: (value: bigint) => value * 1000n,
  timestampFromMicroseconds: (value: bigint) => value,
  timestampFromNanoseconds: (value: bigint) => {
    if (value % 1000n !== 0n) throw new FdlError("timestamp has sub-microsecond precision");
    return value / 1000n;
  },
};

const decimal = (s: SchemaElement) =>
  s.converted_type === "DECIMAL" || s.logical_type?.type === "DECIMAL";

function convert(field: Field, leaf: SchemaElement) {
  if (typeof field.type !== "string" || leaf.num_children || leaf.repetition_type === "REPEATED")
    throw new FdlError("nested exact reads are unsupported");
  if (field.type.startsWith("decimal")) {
    const scale = leaf.logical_type?.type === "DECIMAL" ? leaf.logical_type.scale : leaf.scale;
    const match = /^decimal\(\d+,\s*(\d+)\)$/.exec(field.type);
    if (
      !decimal(leaf) ||
      !match ||
      scale !== Number(match[1]) ||
      scale < 0 ||
      scale > 38 ||
      !["INT32", "INT64", "BYTE_ARRAY", "FIXED_LEN_BYTE_ARRAY"].includes(leaf.type ?? "")
    )
      throw new FdlError("invalid Parquet decimal schema");
    return unscaled;
  }
  if (decimal(leaf)) throw new FdlError("unexpected decimal field");
  return (value: unknown): SqlPrimitive => {
    if (field.type === "timestamp" || field.type === "timestamptz" || field.type === "long") {
      if (typeof value === "bigint") return value;
      if (field.type === "long" && typeof value === "number" && Number.isSafeInteger(value))
        return BigInt(value);
      throw new FdlError("expected integer or microsecond timestamp");
    }
    if (
      typeof value === "number" ||
      typeof value === "boolean" ||
      typeof value === "bigint" ||
      typeof value === "string" ||
      value instanceof Date ||
      value instanceof Uint8Array
    )
      return value;
    throw new FdlError("unsupported physical value");
  };
}

const AHEAD = 8;

function size(value: bigint) {
  const n = Number(value);
  if (!Number.isSafeInteger(n) || n < 0) throw new FdlError("invalid Iceberg size or position");
  return n;
}

// Scan physical values before JavaScript number and Date conversion. Squirreling
// must apply all predicates and limits after position deletes.
export function exactSource(metadata: Metadata, resolver: Resolver): AsyncDataSource {
  const schema = metadata.schemas.find((s) => s["schema-id"] === metadata["current-schema-id"]);
  if (!schema) throw new FdlError("missing current schema");
  const columns = schema.fields.map((f) => f.name);
  const typed = new Map<string, { id: number; type: string }>();
  for (const f of schema.fields)
    if (typeof f.type === "string") typed.set(f.name, { id: f.id, type: f.type });
  return {
    columns,
    scan: ({ columns: wanted, where, signal }) => ({
      appliedWhere: false,
      appliedLimitOffset: false,
      async *rows() {
        signal?.throwIfAborted();
        const current = metadata["current-snapshot-id"];
        if (current == null || current < 0) {
          if (metadata.snapshots?.length) throw new FdlError("missing current snapshot");
          return;
        }
        const names = wanted ?? columns;
        const manifests = await icebergManifests({ metadata, resolver });
        const { dataEntries, deleteEntries } = splitManifestEntries(manifests);
        if (deleteEntries.some((e) => e.data_file.content !== 1))
          throw new FdlError("unsupported Iceberg delete type");
        const { positionDeletesMap } = await fetchDeleteMaps(deleteEntries, resolver);
        const paths = new Set(dataEntries.map((e) => e.data_file.file_path));
        for (const path of positionDeletesMap.keys())
          if (!paths.has(path)) throw new FdlError("unknown delete target");
        // The engine still applies the predicate. This only skips files that hold no such row
        const kept = dataEntries.filter(({ data_file: data }) =>
          mayMatch(where, (name) => {
            const column = typed.get(name);
            return column && manifestLimits(column, data.lower_bounds, data.upper_bounds);
          }),
        );
        const open = async (entry: (typeof kept)[number]) => {
          const data = entry.data_file;
          if (data.file_format.toLowerCase() !== "parquet") throw new FdlError("expected Parquet");
          const total = size(data.record_count);
          const deleted = applicablePositionDeletes(
            entry,
            positionDeletesMap.get(data.file_path),
            metadata,
          );
          for (const p of deleted)
            if (size(p) >= total) throw new FdlError("invalid delete position");
          const file = await resolver.reader(data.file_path, size(data.file_size_in_bytes));
          // Statistics of timestamps in microseconds, as the rows are read
          const footer = await parquetMetadataAsync(file, { parsers });
          if (size(footer.num_rows) !== total) throw new FdlError("Parquet row count mismatch");
          return { total, deleted, file, footer };
        };
        // Footers are read ahead, a few at a time. Rows still come in the order of the files
        const opened: ReturnType<typeof open>[] = [];
        const ahead = (from: number) => {
          const to = Math.min(kept.length, from + AHEAD - opened.length);
          for (const entry of kept.slice(from, to)) {
            const pending = open(entry);
            pending.catch(() => undefined);
            opened.push(pending);
          }
          return to;
        };
        for (let next = ahead(0); opened.length; next = ahead(next)) {
          signal?.throwIfAborted();
          const { total, deleted, file, footer } = await opened[0];
          opened.shift();
          const leaves = parquetSchema(footer).children.map((c) => c.element);
          const projection = names.map((name) => {
            const field = schema.fields.find((f) => f.name === name);
            if (!field) throw new FdlError("unknown column " + name);
            const leaf = leaves.find((c) => c.field_id === field.id);
            if (!leaf) {
              if (
                field.required ||
                field["initial-default"] != null ||
                leaves.some((c) => c.field_id == null)
              )
                throw new FdlError("unresolved column " + name);
              return { name };
            }
            return { name, key: leaf.name, decode: convert(field, leaf) };
          });
          const physical = projection.flatMap((p) => (p.key === undefined ? [] : [p.key]));
          const raw = {
            ...footer,
            schema: footer.schema.map((s) =>
              decimal(s) ? { ...s, converted_type: undefined, logical_type: undefined } : s,
            ),
          };
          let start = 0;
          for (const group of footer.row_groups) {
            signal?.throwIfAborted();
            const end = start + size(group.num_rows);
            const limits = (name: string) => {
              const column = typed.get(name);
              const leaf = column && leaves.find((c) => c.field_id === column.id);
              const statistics = leaf
                ? group.columns.find(
                    ({ meta_data: m }) =>
                      m?.path_in_schema.length === 1 && m.path_in_schema[0] === leaf.name,
                  )?.meta_data?.statistics
                : undefined;
              return column && statistics
                ? statisticLimits(column.type, statistics.min_value, statistics.max_value)
                : undefined;
            };
            if (!mayMatch(where, limits)) {
              start = end;
              continue;
            }
            const rows = physical.length
              ? await parquetReadObjects({
                  file,
                  metadata: raw,
                  columns: physical,
                  rowStart: start,
                  rowEnd: end,
                  compressors,
                  parsers,
                  utf8: false,
                })
              : undefined;
            if (rows && rows.length !== end - start) throw new FdlError("short Parquet read");
            for (let i = start; i < end; i++) {
              if (deleted.has(BigInt(i))) continue;
              const row = rows?.[i - start];
              const output: Record<string, SqlPrimitive> = {};
              for (const p of projection) {
                const value: unknown = p.key !== undefined ? row?.[p.key] : null;
                if (value === undefined) throw new FdlError("missing Parquet value");
                output[p.name] = value === null || !p.decode ? null : p.decode(value);
              }
              yield asyncRow(output, names);
            }
            start = end;
          }
          if (start !== total) throw new FdlError("Parquet row group count mismatch");
        }
      },
    }),
  };
}
