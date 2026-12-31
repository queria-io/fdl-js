import { type restCatalogLoadTable } from "icebird";
import { parseIcebergJson } from "icebird/src/json.js";
import { FdlError } from "./repo.js";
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
  const tables = new Map<string, Metadata>();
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
    const expected =
      url.slice(0, url.lastIndexOf("/rest/")) + "/catalog/" + url.split("/").at(-1) + "/";
    if (!new URL(metadata.location).href.startsWith(expected))
      throw new FdlError("Iceberg table outside pinned commit");
    tables.set(ref, metadata);
    return metadata;
  };
}

export function isTable(m: unknown): m is Metadata {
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
