import { inventory, type InventoryLimits } from "./inventory.js";

import { NotFoundError, type Store } from "./store.js";

export class FdlError extends Error {}

/** The version's data was deleted: the version is expired or withdrawn */
export class ExpiredError extends FdlError {}

/** The version list, the only file of a dataset that readers find versions in */
const LIST = "datapackage.json";

/** The schemas of the commit manifests this reader knows: FDL 2.0, and the previews before it */
const SCHEMA = /\/(schemas\/v2\/manifest|profiles\/2\/datapackage)\.json$/;

/** A column, or a field inside one, in a manifest */
export type Field = {
  /** A field inside a list or a map has none */
  name?: string;
  /** The field_id the column has in every data file */
  "fdl:id": number;
  /** The Iceberg type */
  "fdl:type": string;
  "fdl:fields"?: Field[];
  "fdl:element"?: Field;
  "fdl:key"?: Field;
  "fdl:value"?: Field;
  [k: string]: unknown;
};

export type FileEntry = {
  path: string;
  bytes: number;
  rows: number;
  hash?: string;
  deletes?: { path: string; bytes: number; rows: number; hash?: string };
  [k: string]: unknown;
};

/**
 * A table, or a document, which has a path and no data files. A table has the paths of its data files
 * only where any Parquet reader can read them as they are, so find them with tableFiles
 */
export type Resource = {
  name: string;
  path?: string | string[];
  schema?: { fields: Field[] };
  "fdl:files"?: FileEntry[];
  [k: string]: unknown;
};

/** A commit manifest (datapackage-<ID>.json, or commits/<ID>.json before FDL 2.0) */
export type Manifest = {
  $schema: string;
  name: string;
  /** The dataset's ID */
  id?: string;
  /** The dataset's ID before FDL 2.0 */
  "fdl:id"?: string;
  "fdl:commit": string;
  created: string;
  resources: Resource[];
  [k: string]: unknown;
};

/** One version of a dataset */
export type Version = {
  /** The commit ID, which names the content */
  commit: string;
  /** The version number. A commit that is not published has none */
  number?: string;
  /** When the commit was made (ISO 8601) */
  created: string;
  manifest: Manifest;
  inventory?: Map<string, DataFile[]>;
};

/** A column of a table. id is the field_id it has in every data file */
export type Column = { id: number; name: string; type: string; children?: Column[] };

/** A data file to read: its key in the store, and its rows and size from the manifest */
export type DataFile = {
  deleted?: Set<number>;
  key: string;
  rows: number;
  bytes: number;
  /** The file that lists the positions of the data file's deleted rows */
  deletes?: { key: string; rows: number; bytes: number };
  /** The table's columns, to find them in the file by field_id */
  columns?: Column[];
};

// A relative path that stays under the root: no control characters (URLs drop tabs and newlines),
// backslashes, query or fragment, and no empty, "." or ".." segment. Dot segments are also caught
// percent-encoded, since URLs resolve %2e%2e as ..
const safe = (path: string) =>
  path !== "" &&
  ![...path].some((c) => c < " " || c === "\u007f" || c === "\\" || c === "?" || c === "#") &&
  path
    .replace(/%2e/gi, ".")
    .split("/")
    .every((part) => part !== "" && part !== "." && part !== ".." && !/%(2f|5c)/i.test(part));

/** The key of a path the dataset names, which must stay under its root */
export const keyOf = (path: string, what: string): string => {
  if (!safe(path)) throw new FdlError(`${what} names a file outside the dataset: ${path}`);
  return path;
};

// A pinned index can have just the descriptor and no release list. A
// listed commit must still go through the SDK's expiry and withdrawal checks.
async function select(store: Store, version: string) {
  const text = await store.text(LIST);
  const listing: { resources: { "fdl:commit": string; path?: string }[] } =
    text === null ? { resources: [] } : JSON.parse(text);
  if (!Array.isArray(listing.resources)) throw new FdlError("Invalid version list");
  if (
    /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(version) &&
    !listing.resources.some((r) => r["fdl:commit"] === version)
  ) {
    return {
      dataset: { commit: version, hash: undefined, id: undefined, version: undefined },
      path: `datapackage-${version}.json`,
      fallback: `commits/${version}.json`,
    };
  }
  if (!text) throw new NotFoundError(LIST);
  const { resolve, ExpiredError: Withdrawn } = await import("@queria-io/fdl");
  // Only expose the already fetched list. The SDK never connects to this URL.
  const root = "https://store.invalid/";
  try {
    const dataset = await resolve(root, {
      version,
      fetch: async (url) => {
        if (url !== root + LIST) throw new FdlError("Expected a published version");
        return new Response(text);
      },
    });
    const { commit } = dataset;
    const path =
      listing.resources.find((r) => r["fdl:commit"] === commit)?.path ??
      `datapackage-${commit}.json`;
    if (path !== `datapackage-${commit}.json` && path !== `commits/${commit}.json`)
      throw new FdlError("Invalid manifest path");
    return { dataset, path, fallback: undefined };
  } catch (e) {
    if (e instanceof Withdrawn) throw new ExpiredError(e.message);
    throw e;
  }
}

export const currentCommit = async (store: Store, rev: string) =>
  (await select(store, rev)).dataset.commit;

/** Open a published version. When provided, load file lists only for the requested tables. */
export async function open(
  store: Store,
  rev = "latest",
  tables?: readonly string[],
): Promise<Version> {
  const { dataset, path, fallback } = await select(store, rev);
  const text = (await store.text(path)) ?? (fallback ? await store.text(fallback) : null);
  if (!text) throw new NotFoundError(path);
  if (dataset.hash) {
    const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text));
    const hex = Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, "0")).join("");
    if (dataset.hash !== "sha256:" + hex) throw new FdlError("Manifest checksum mismatch");
  }
  const manifest: Manifest = JSON.parse(text);
  if (manifest["fdl:withdrawn"] !== undefined || manifest["fdl:expired"] !== undefined)
    throw new ExpiredError("Version is unavailable");
  if (
    !SCHEMA.test(manifest.$schema) ||
    manifest["fdl:commit"] !== dataset.commit ||
    !Array.isArray(manifest.resources) ||
    (dataset.id && (manifest.id ?? manifest["fdl:id"]) !== dataset.id)
  )
    throw new FdlError("Invalid commit manifest");
  const index = new Map<string, DataFile[]>();
  const names = tables && new Set(tables.map(qualified));
  const missing = manifest.resources.filter(
    (r) =>
      ((r.type === "table" && r["fdl:files"] === undefined) ||
        r["fdl:files"]?.some((f) => f.deletes)) &&
      (!names || names.has(qualified(r.name))),
  );
  for (let i = 0; i < missing.length; i += 4)
    await Promise.all(
      missing.slice(i, i + 4).map(async (r) => {
        const active = await loadInventory(store, dataset.commit, r);
        if (active) index.set(qualified(r.name), active);
      }),
    );
  return {
    commit: dataset.commit,
    number: dataset.version,
    created: manifest.created,
    manifest,
    inventory: index,
  };
}
/** The full name of a table. Before FDL 2.0, fdl add left out the schema of a table in main */
const qualified = (table: string) => (table.includes(".") ? table : `main.${table}`);

const tableOf = (version: Version, table: string): Resource | undefined =>
  version.manifest.resources.find(
    (r) =>
      (Array.isArray(r["fdl:files"]) || r.type === "table") &&
      qualified(r.name) === qualified(table),
  );

/** The names (schema.table) of the version's tables */
export const tableNames = (version: Version): string[] =>
  version.manifest.resources.flatMap((r) =>
    Array.isArray(r["fdl:files"]) || r.type === "table" ? [qualified(r.name)] : [],
  );

const childrenOf = (field: Field): Column[] => [
  ...(field["fdl:fields"] ?? []).map((f) => column(f, "")),
  ...(field["fdl:element"] ? [column(field["fdl:element"], "element")] : []),
  ...(field["fdl:key"] ? [column(field["fdl:key"], "key")] : []),
  ...(field["fdl:value"] ? [column(field["fdl:value"], "value")] : []),
];

const column = (field: Field, name: string): Column => {
  const children = childrenOf(field);
  return {
    id: field["fdl:id"],
    name: field.name ?? name,
    type: field["fdl:type"],
    ...(children.length > 0 ? { children } : {}),
  };
};

/**
 * The data files of a table (schema.table), or undefined when the version has no such table.
 * Each carries its delete file and the table's columns, so openParquet and readRows leave out
 * deleted rows and find renamed columns by field_id
 */
export const tableFiles = (version: Version, table: string): DataFile[] | undefined => {
  const found = tableOf(version, table);
  if (!found) return undefined;
  const columns = (found.schema?.fields ?? []).map((f) => column(f, ""));
  if (version.inventory?.has(qualified(table)) || !Array.isArray(found["fdl:files"])) {
    const files = version.inventory?.get(qualified(table));
    if (!files) throw new FdlError("File inventory not loaded for " + table);
    return files.map((f) => ({ ...f, columns }));
  }
  const file = (f: { path: string; rows: number; bytes: number }) => ({
    key: keyOf(f.path, table),
    rows: f.rows,
    bytes: f.bytes,
  });
  return (found["fdl:files"] ?? []).map((f) => ({
    ...file(f),
    ...(f.deletes ? { deletes: file(f.deletes) } : {}),
    columns,
  }));
};

async function loadInventory(store: Store, commit: string, r: Resource, limits?: InventoryLimits) {
  const name = qualified(r.name);
  const legacy = r["fdl:files"];
  const active = await inventory(store, commit, name, r.schema?.fields ?? [], limits);
  if (!active) {
    if (legacy) return; // An older mirror may have only position-delete Parquet.
    throw new FdlError("Missing catalog table " + name);
  }
  if (legacy) {
    const byKey = new Map(active.map((f) => [f.key, f]));
    if (
      legacy.length !== active.length ||
      legacy.some((f) => {
        const file = byKey.get(f.path);
        return (
          !file ||
          f.bytes !== file.bytes ||
          f.rows !== file.rows ||
          (f.deletes?.rows ?? 0) !== (file.deleted?.size ?? 0)
        );
      })
    )
      throw new FdlError("Catalog disagrees with manifest for " + name);
  }
  return active;
}

/** Resolve one table from an already verified descriptor, without reading the release list again. */
export async function resolveTableFiles(
  store: Store,
  version: Version,
  table: string,
  limits?: InventoryLimits,
): Promise<DataFile[] | undefined> {
  const resource = tableOf(version, table);
  if (!resource) return;
  const legacy = resource["fdl:files"];
  if (legacy && !legacy.some((f) => f.deletes)) return tableFiles(version, table);
  const active = await loadInventory(store, version.commit, resource, limits);
  return tableFiles(
    active ? { ...version, inventory: new Map([[qualified(table), active]]) } : version,
    table,
  );
}
