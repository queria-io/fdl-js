import { isTable } from "../catalog.js";
import { keyOf, type Field, type DataFile } from "./repo.js";
import type { Store } from "./store.js";

function check(ok: unknown): asserts ok {
  if (!ok) throw new Error("Invalid Iceberg file inventory");
}
function count(n: number | bigint) {
  const v = Number(n);
  check(Number.isSafeInteger(v) && v >= 0);
  return v;
}

export class InventoryLimitError extends Error {}
export type InventoryLimits = {
  maxDeletedRows?: number;
};

/** Resolve only the active snapshot. Never follow arbitrary URLs from a catalog. */
export async function inventory(
  store: Store,
  commit: string,
  name: string,
  fields: Field[],
  limits?: InventoryLimits,
) {
  check(/^[a-f0-9-]+$/i.test(commit));
  // The top-level icebergManifests reads all manifests in parallel and omits
  // manifest content flags. Stream one at a time and verify each entry's type.
  const { parseIcebergJson } = await import("icebird/src/json.js");
  const { icebergManifestList, fetchManifestEntries } = await import("icebird/src/manifest.js");
  check(/^[a-zA-Z_][a-zA-Z0-9_]*\.[a-zA-Z_][a-zA-Z0-9_]*$/.test(name));
  const [ns, table] = name.split(".");
  const text = await store.text(`rest/${commit}/v1/namespaces/${ns}/tables/${table}`);
  if (text === null) return null;
  const response = parseIcebergJson(text);
  const metadata: unknown = response.metadata;
  check(isTable(metadata));
  check(response["metadata-location"] === metadata.location + "/metadata/v1.metadata.json");
  const scope = `catalog/${commit}/${name}`;
  const location = new URL(metadata.location);
  check(
    /^https?:$/.test(location.protocol) &&
      !location.search &&
      !location.hash &&
      location.href === metadata.location &&
      location.pathname.endsWith("/" + scope),
  );
  const root = location.href.slice(0, -scope.length);
  const schema = metadata.schemas.find((s) => s["schema-id"] === metadata["current-schema-id"]);
  check(
    schema &&
      fields.length === schema.fields.length &&
      fields.every((f) => schema.fields.some((c) => c.name === f.name && c.id === f["fdl:id"])),
  );
  let remaining = 32 * 1024 * 1024;
  async function read(key: string, length?: number) {
    const size = length ?? (await store.size(key));
    check(size !== null && count(size) > 0);
    if ((remaining -= size) < 0) throw new InventoryLimitError("Metadata budget exceeded");
    const bytes = await store.range(key, 0, size);
    check(bytes.byteLength === size);
    return bytes;
  }
  const resolver = {
    reader: async (url: string, length?: number) => {
      const base = metadata.location + "/metadata/";
      check(url.startsWith(base) && /^[\w.-]+\.avro$/.test(url.slice(base.length)));
      return read(url.slice(root.length), length);
    },
  };
  const { snapshot, manifests } = await icebergManifestList({ metadata, resolver });
  const files = new Map<string, DataFile>();
  let rows = 0,
    deleted = 0;
  const vectorsByFile = new Map<
    DataFile,
    { offset: number; length: number; referencedDataFile: string; rows: number }
  >();
  const key = scope + "/data/deletes.puffin";
  let bytes: number | undefined;
  for (const m of manifests.sort((a, b) => a.content - b.content)) {
    check(m.content === 0 || m.content === 1);
    for (const { status, data_file: f } of await fetchManifestEntries(m, resolver)) {
      if (status === 2) continue;
      check((status === 0 || status === 1) && f.content === m.content);
      const size = count(f.file_size_in_bytes),
        n = count(f.record_count);
      if (f.content === 0) {
        check(
          f.file_path.startsWith(root + "tables/") &&
            f.file_format.toLowerCase() === "parquet" &&
            !files.has(f.file_path),
        );
        files.set(f.file_path, {
          key: keyOf(f.file_path.slice(root.length), name),
          bytes: size,
          rows: n,
        });
        rows += n;
      } else {
        check(
          f.file_format.toLowerCase() === "puffin" &&
            f.file_path === metadata.location + "/data/deletes.puffin" &&
            f.referenced_data_file &&
            f.content_offset !== undefined &&
            f.content_size_in_bytes !== undefined,
        );
        const file = files.get(f.referenced_data_file);
        check(file && !vectorsByFile.has(file) && n <= file.rows);
        if (limits?.maxDeletedRows !== undefined && deleted + n > limits.maxDeletedRows)
          throw new InventoryLimitError("Deletion vector budget exceeded");
        const offset = count(f.content_offset),
          length = count(f.content_size_in_bytes);
        check(length > 0 && offset + length <= size && (bytes === undefined || bytes === size));
        bytes = size;
        vectorsByFile.set(file, {
          offset,
          length,
          referencedDataFile: f.referenced_data_file,
          rows: n,
        });
        deleted += n;
      }
    }
  }
  const summary = snapshot.summary;
  check(
    summary &&
      summary["total-data-files"] === String(files.size) &&
      summary["total-records"] === String(rows) &&
      (summary["total-delete-files"] ?? "0") === String(vectorsByFile.size) &&
      (summary["total-position-deletes"] ?? "0") === String(deleted),
  );
  // Listing objects must not decode a deletion vector or return a readable
  // DataFile with its deletes missing.
  return {
    objects() {
      const entries = [...files.values()].map(({ key, bytes }) => ({ key, bytes }));
      if (bytes !== undefined) entries.push({ key, bytes });
      return entries;
    },
    async dataFiles() {
      if (bytes !== undefined) {
        const { puffinReadDeletionVector } = await import("icebird/src/puffin/puffin.js");
        const puffin = await read(key, bytes);
        for (const [file, vector] of vectorsByFile) {
          const positions = await puffinReadDeletionVector(puffin, vector);
          check(positions.size === vector.rows);
          file.deleted = new Set();
          for (const pos of positions) {
            check(count(pos) < file.rows);
            file.deleted.add(Number(pos));
          }
        }
      }
      return [...files.values()];
    },
  };
}
