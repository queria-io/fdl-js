// FDL serves the REST responses as objects. Using the caller's Store keeps the same
// authentication and transport for the catalog, Avro and Parquet (including R2 and disk).
import type { restCatalogLoadTable } from "icebird";
import { parseIcebergJson } from "icebird/src/json.js";
import { FdlError, COMMIT_ID } from "./repo.js";
import type { Store } from "./store.js";

export type TableMetadata = Awaited<ReturnType<typeof restCatalogLoadTable>>["metadata"];

type Json = Record<string, unknown>;

const object = (value: unknown): value is Json =>
  typeof value === "object" && value !== null && !Array.isArray(value);

const response = (text: string, key: string): Json => {
  try {
    // Icebird keeps snapshot IDs outside the safe integer range as bigint.
    const body: unknown = parseIcebergJson(text);
    if (object(body)) return body;
  } catch {
    // Avoid printing the response, which can contain credentials.
  }
  throw new FdlError(`invalid Iceberg REST response at ${key}`);
};

const root = async (store: Store, commit: string): Promise<string> => {
  if (!COMMIT_ID.test(commit)) throw new FdlError("invalid REST catalog commit");
  const base = `rest/${commit}/v1/`;
  const key = base + "config";
  const text = await store.text(key);
  if (text === null) throw new FdlError(`missing Iceberg REST catalog at ${key}`);
  const { overrides = {}, defaults = {} } = response(text, key);
  if (!object(overrides) || !object(defaults)) throw new FdlError(`invalid config at ${key}`);
  const prefix = overrides.prefix ?? defaults.prefix ?? "";
  if (prefix === "") return base;
  if (typeof prefix !== "string" || !/^[a-zA-Z0-9_-]+(?:\/[a-zA-Z0-9_-]+)*$/.test(prefix))
    throw new FdlError(`invalid catalog prefix at ${key}`);
  return base + prefix + "/";
};

// The static catalog has one namespace level. Both identifiers follow the CLI's grammar.
const identifier = (name: unknown): name is string =>
  typeof name === "string" && /^[a-z_][a-z0-9_]*$/.test(name);

export const loadTable = async (
  store: Store,
  commit: string,
  table: string,
): Promise<TableMetadata | undefined> => {
  const parts = table.includes(".") ? table.split(".") : ["main", table];
  if (parts.length !== 2 || !parts.every(identifier)) throw new FdlError("invalid table name");
  const [ns, name] = parts;
  const key = (await root(store, commit)) + `namespaces/${ns}/tables/${name}`;
  const text = await store.text(key);
  if (text === null) return undefined;
  const { metadata } = response(text, key);
  if (
    !object(metadata) ||
    typeof metadata.location !== "string" ||
    !metadata.location ||
    !Array.isArray(metadata.schemas) ||
    !Number.isInteger(metadata["current-schema-id"]) ||
    !metadata.schemas.some(
      (s) =>
        object(s) && s["schema-id"] === metadata["current-schema-id"] && Array.isArray(s.fields),
    )
  )
    throw new FdlError(`invalid Iceberg table metadata at ${key}`);
  return metadata as unknown as TableMetadata;
};

const listing = async (store: Store, key: string, field: string): Promise<unknown[]> => {
  // A folder cannot also be a file, so local listings live in index.html.
  const text = (await store.text(key)) ?? (await store.text(key + "/index.html"));
  if (text === null) throw new FdlError(`missing Iceberg listing at ${key}`);
  const body = response(text, key);
  if (body["next-page-token"] != null && body["next-page-token"] !== "")
    throw new FdlError(`static Iceberg listings cannot be paginated at ${key}`);
  const items = body[field];
  if (!Array.isArray(items)) throw new FdlError(`invalid Iceberg listing at ${key}`);
  return items;
};

const namespace = (ns: unknown): string => {
  if (!Array.isArray(ns) || ns.length !== 1 || !identifier(ns[0]))
    throw new FdlError("invalid Iceberg namespace");
  return ns[0];
};

export const listTables = async (store: Store, commit: string): Promise<string[]> => {
  const key = (await root(store, commit)) + "namespaces";
  const names = (await listing(store, key, "namespaces")).map(namespace);
  if (new Set(names).size !== names.length) throw new FdlError("duplicate Iceberg namespace");
  const tables = await Promise.all(
    names.map(async (ns) => {
      const items = await listing(store, `${key}/${ns}/tables`, "identifiers");
      return items.map((id) => {
        if (!object(id) || namespace(id.namespace) !== ns || !identifier(id.name))
          throw new FdlError(`invalid Iceberg table identifier in ${ns}`);
        return ns + "." + id.name;
      });
    }),
  );
  const result = tables.flat();
  if (new Set(result).size !== result.length) throw new FdlError("duplicate Iceberg table");
  return result;
};
