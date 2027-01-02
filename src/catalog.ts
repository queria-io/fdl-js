import { type restCatalogLoadTable } from "icebird";
import { parseIcebergJson } from "icebird/src/json.js";
import { COMMIT, FdlError } from "./repo.js";
import type { transport } from "./transport.js";

export type Metadata = Awaited<ReturnType<typeof restCatalogLoadTable>>["metadata"];

function record(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

// Icebird 0.10's REST client uses global fetch. Use the same transport for
// catalog JSON and objects, retaining Icebird's lossless snapshot ID parser.
export async function catalogAt(
  url: string,
  { request }: ReturnType<typeof transport>,
  configSignal?: AbortSignal,
) {
  const base = url + "/v1/";
  type Read = (url: string) => Promise<string | null>;
  async function get(path: string, signal?: AbortSignal, read?: Read) {
    const text = read ? await read(base + path) : await fetchText(path, signal);
    if (text === null) throw new FdlError("Missing Iceberg table");
    const body: unknown = parseIcebergJson(text);
    signal?.throwIfAborted();
    if (!record(body)) throw new FdlError("Invalid Iceberg REST response");
    return body;
  }
  async function fetchText(path: string, signal?: AbortSignal) {
    const response = await request(base + path, { signal });
    if (!response.ok)
      throw new FdlError("Iceberg REST HTTP " + response.status + " reading " + path);
    return response.text();
  }
  const { defaults = {}, overrides = {} } = await get("config", configSignal);
  if (!record(defaults) || !record(overrides)) throw new FdlError("Invalid catalog configuration");
  const prefix = overrides.prefix ?? defaults.prefix ?? "";
  if (
    typeof prefix !== "string" ||
    (prefix && !/^[a-zA-Z0-9_-]+(?:\/[a-zA-Z0-9_-]+)*$/.test(prefix))
  )
    throw new FdlError("Invalid catalog prefix");
  const catalog = url.slice(0, url.lastIndexOf("/rest/")) + "/catalog/";
  const pinned = catalog + url.split("/").at(-1) + "/";
  const tables = new Map<string, { metadata: Metadata; shared?: string }>();
  return async (ref: string, signal?: AbortSignal, read?: Read) => {
    signal?.throwIfAborted();
    const cached = tables.get(ref);
    if (cached) return cached;
    const names = ref.split(".");
    const table = names.pop();
    if (!table || [...names, table].some((name) => !name || /[\\/?#]/.test(name)))
      throw new FdlError("Invalid table name");
    const ns = names.map(encodeURIComponent).join("%1F") || "main";
    const body = await get(
      (prefix ? prefix + "/" : "") + "namespaces/" + ns + "/tables/" + encodeURIComponent(table),
      signal,
      read,
    );
    const metadata = body.metadata;
    if (!isTable(metadata)) throw new FdlError("Invalid Iceberg metadata for " + ref);
    const pointer = body["metadata-location"];
    const shared = catalog + "shared/";
    const location = metadata.location;
    if (location.startsWith(shared)) {
      const id = location.slice(shared.length).split("/")[0];
      if (
        !id ||
        !COMMIT.test(id) ||
        ![ns, table].every((name) => /^[a-z_][a-z0-9_]*$/.test(name)) ||
        location !== shared + id + "/" + ns + "." + table ||
        pointer !== location + "/metadata/v1.metadata.json" ||
        !ordinarySnapshot(metadata, id)
      )
        throw new FdlError("Invalid shared Iceberg table for " + ref);
      const entry = { metadata, shared: location + "/metadata/" };
      tables.set(ref, entry);
      return entry;
    }
    if (
      !new URL(location).href.startsWith(pinned) ||
      (pointer !== undefined &&
        (typeof pointer !== "string" || !new URL(pointer).href.startsWith(pinned)))
    )
      throw new FdlError("Iceberg table outside pinned commit");
    const entry = { metadata, shared: undefined };
    tables.set(ref, entry);
    return entry;
  };
}

function isTable(m: unknown): m is Metadata {
  return (
    record(m) &&
    (m["format-version"] === 2 || m["format-version"] === 3) &&
    typeof m.location === "string" &&
    Number.isInteger(m["current-schema-id"]) &&
    Array.isArray(m.schemas) &&
    m.schemas.some(
      (s) => record(s) && s["schema-id"] === m["current-schema-id"] && Array.isArray(s.fields),
    ) &&
    Array.isArray(m["partition-specs"]) &&
    Array.isArray(m.snapshots)
  );
}

function nonSpatial(type: unknown, depth = 0): boolean {
  if (typeof type === "string") return !/^geo/i.test(type);
  if (depth > 64 || !record(type)) return false;
  if (type.type === "list") return nonSpatial(type.element, depth + 1);
  if (type.type === "map")
    return nonSpatial(type.key, depth + 1) && nonSpatial(type.value, depth + 1);
  return (
    type.type === "struct" &&
    Array.isArray(type.fields) &&
    type.fields.every((field) => record(field) && nonSpatial(field.type, depth + 1))
  );
}

// The shared layout represents a single FDL snapshot without deletion
// vectors or spatial columns. Keep the ordinary commit layout for those.
function ordinarySnapshot(m: Metadata, origin: string) {
  // The FDL writer uses the creation UUIDv7's 48-bit timestamp as its
  // snapshot ID and sequence number, even after the first release expires.
  const sequence = Number.parseInt(origin.slice(0, 13).replace("-", ""), 16);
  const snapshot = m.snapshots?.[0];
  return (
    m["format-version"] === 3 &&
    m.snapshots?.length === 1 &&
    snapshot != null &&
    m["last-sequence-number"] === sequence &&
    m["last-updated-ms"] === sequence &&
    m["current-snapshot-id"] === sequence &&
    snapshot["snapshot-id"] === sequence &&
    snapshot["sequence-number"] === sequence &&
    snapshot["timestamp-ms"] === sequence &&
    snapshot["manifest-list"] === m.location + "/metadata/snap-1.avro" &&
    snapshot.summary?.operation === "append" &&
    !Object.keys(snapshot.summary).some((name) => /delete|dvs/.test(name)) &&
    m.schemas.length === 1 &&
    m.schemas[0]?.fields.every((field) => nonSpatial(field?.type))
  );
}
