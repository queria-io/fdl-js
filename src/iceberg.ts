import { rangeReader } from "./ranges.js";
import type { OpenOptions } from "./parquet.js";
import { icebergManifests } from "icebird";
import { splitManifestEntries } from "icebird/src/manifest.js";
import { fetchDeleteMaps } from "icebird/src/fetch.js";
import { applicablePositionDeletes } from "icebird/src/delete.js";
import { listTables, loadTable, type TableMetadata } from "./catalog.js";
import { FdlError, safe, type Column, type Version, type DataFile } from "./repo.js";
import { NotFoundError } from "./store.js";

type Field = TableMetadata["schemas"][number]["fields"][number];
const column = ({ id, name, type }: Pick<Field, "id" | "name" | "type">): Column => {
  if (typeof type === "string") return { id, name, type };
  const children =
    type.type === "struct"
      ? type.fields.map(column)
      : type.type === "list"
        ? [column({ id: type["element-id"], name: "element", type: type.element })]
        : [
            column({ id: type["key-id"], name: "key", type: type.key }),
            column({ id: type["value-id"], name: "value", type: type.value }),
          ];
  return { id, name, type: type.type, children };
};

// A local mirror or an R2 binding may have a different root from the published
// URL. Never make a request to a host named by a manifest.
export function objectKey(root: string, path: string): string {
  if (!path.startsWith(root)) throw new FdlError("Iceberg object outside dataset");
  const key = path.slice(root.length);
  if (!safe(key)) throw new FdlError("unsafe Iceberg key");
  return key;
}

function size(n: unknown) {
  const value = Number(n);
  if (n == null || !Number.isSafeInteger(value) || value < 0)
    throw new FdlError("invalid Iceberg size or position");
  return value;
}

export const tableNames = ({ store, commit }: Version) => listTables(store, commit);

export async function openIceberg(
  { store, commit }: Version,
  table: string,
  options: OpenOptions & { maxGapBytes?: number } = {},
) {
  const metadata = await loadTable(store, commit, table);
  if (!metadata) return undefined;
  if (metadata["format-version"] !== 3) throw new FdlError("expected an FDL Iceberg v3 table");
  const suffix = `/catalog/${commit}/${table.includes(".") ? table : "main." + table}`;
  if (!metadata.location.endsWith(suffix)) throw new FdlError("unexpected Iceberg table location");
  const root = metadata.location.slice(0, -suffix.length) + "/";
  const schema = metadata.schemas.find((s) => s["schema-id"] === metadata["current-schema-id"]);
  if (!schema) throw new FdlError("missing current schema");
  const columns = schema.fields.map(column);
  const empty = metadata["current-snapshot-id"] == null || metadata["current-snapshot-id"] === -1;
  if (empty) {
    if (metadata.snapshots?.length) throw new FdlError("missing current snapshot");
  }
  const resolver = {
    reader: async (path: string, length?: number) => {
      const key = objectKey(root, path);
      const n = length ?? (await store.size(key));
      if (n === null) throw new NotFoundError(key);
      const byteLength = size(n);
      const read = rangeReader(store, key, options);
      return {
        byteLength,
        slice: async (start: number, end = byteLength) => {
          if (size(start) > size(end) || end > byteLength)
            throw new FdlError("invalid Iceberg range");
          if (start === end) return new ArrayBuffer(0);
          const bytes = await read(start, end);
          if (bytes.byteLength !== end - start) throw new FdlError("short Iceberg read");
          return bytes;
        },
      };
    },
  };
  return { columns, root, resolver, metadata, empty };
}
export type IcebergTable = NonNullable<Awaited<ReturnType<typeof openIceberg>>>;
export async function tableFiles(version: Version, table: string): Promise<DataFile[] | undefined> {
  const source = await openIceberg(version, table);
  return source && dataFiles(source);
}
export async function dataFiles({
  metadata,
  resolver,
  columns,
  empty,
  root,
}: IcebergTable): Promise<DataFile[]> {
  if (empty) return [];
  const manifests = await icebergManifests({ metadata, resolver });
  const { dataEntries, deleteEntries } = splitManifestEntries(manifests);
  if (deleteEntries.some((e) => e.data_file.content !== 1))
    throw new FdlError("unsupported Iceberg delete type");
  const { positionDeletesMap } = await fetchDeleteMaps(deleteEntries, resolver);
  const dataPaths = new Set(dataEntries.map((e) => e.data_file.file_path));
  for (const path of positionDeletesMap.keys()) {
    if (!dataPaths.has(path)) throw new FdlError("position delete refers to an unknown data file");
  }
  return dataEntries.map((entry) => {
    const f = entry.data_file;
    if (f.file_format.toLowerCase() !== "parquet") throw new FdlError("expected Parquet");
    const rows = size(f.record_count);
    const positions = applicablePositionDeletes(
      entry,
      positionDeletesMap.get(f.file_path),
      metadata,
    );
    const deleted = new Set<number>();
    for (const p of positions) {
      const pos = size(p);
      if (pos >= rows) throw new FdlError("delete position outside data file");
      deleted.add(pos);
    }
    return {
      key: objectKey(root, f.file_path),
      rows,
      bytes: size(f.file_size_in_bytes),
      columns,
      ...(deleted.size ? { deleted } : {}),
    };
  });
}
