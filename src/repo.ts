// Resolve package versions independently of Iceberg table reads.
import { httpStore, type HttpOptions, NotFoundError, type Store } from "./store.js";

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
  type?: string;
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

/** A pinned catalog. Reading tables never loads the optional package description. */
export type Version = {
  commit: string;
  number?: string;
  created?: string;
  store: Store;
  describe: () => Promise<Manifest>;
};

/** A column of a table. id is the field_id it has in every data file */
export type Column = { id: number; name: string; type: string; children?: Column[] };

/** A data file to read: its key in the store, and its rows and size from Iceberg */
export type DataFile = {
  key: string;
  rows: number;
  bytes: number;
  /** Physical row positions resolved by Icebird. */
  deleted?: Set<number>;
  /** The table's columns, to find them in the file by field_id */
  columns?: Column[];
};

/** A version in the version list */
type Listed = {
  created?: string;
  path: string;
  "fdl:version": string;
  "fdl:commit": string;
  "fdl:expired"?: string;
  "fdl:withdrawn"?: string;
};

export const COMMIT_ID = /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

// A relative path that stays under the root: no control characters (URLs drop tabs and newlines),
// backslashes, query or fragment, and no empty, "." or ".." segment. Dot segments are also caught
// percent-encoded, since URLs resolve %2e%2e as ..
export const safe = (path: string) =>
  path !== "" &&
  ![...path].some((c) => c < " " || c === "\u007f" || c === "\\" || c === "?" || c === "#") &&
  path
    .replace(/%2e/gi, ".")
    .split("/")
    .every((part) => part !== "" && part !== "." && part !== ".." && !/%(2f|5c)/i.test(part));

/** The key of a path the dataset names, which must stay under its root */
const keyOf = (path: string, what: string): string => {
  if (!safe(path)) throw new FdlError(`${what} names a file outside the dataset: ${path}`);
  return path;
};

/** The three numbers of a version number, or undefined when it is not one that FDL gives */
const numbers = (version: string): number[] | undefined =>
  /^\d+\.\d+\.\d+$/.test(version) ? version.split(".").map(Number) : undefined;

const compare = (a: number[], b: number[]): number =>
  a.reduce((order, n, i) => order || n - b[i]!, 0);

/** Whether a version number is one that rev ("latest", "1.4.27" or "^1.4") asks for */
const asked = (rev: string): ((version: number[]) => boolean) => {
  if (rev === "latest") return () => true;
  const exact = numbers(rev);
  if (exact) return (v) => compare(v, exact) === 0;
  const range = /^\^(\d+(?:\.\d+){0,2})$/.exec(rev)?.[1]?.split(".").map(Number);
  if (!range) throw new FdlError(`not a version: ${rev}`);
  const from = [...range, 0, 0].slice(0, 3);
  return (v) => v[0] === from[0] && compare(v, from) >= 0;
};

/**
 * The error for a file that a dataset of FDL v2 has. Where fdl.json is there instead, it says which
 * version of this package reads the dataset. Where both are there, the dataset moved to v2 in place
 */
const missing = async (store: Store, key: string): Promise<Error> => {
  const [v1, v2] = await Promise.all(
    ["fdl.json", LIST].map((k) => store.text(k).catch(() => null)),
  );
  return v1 === null || v2 !== null
    ? new NotFoundError(key)
    : new FdlError(
        "this dataset is published with FDL v1 (fdl.json), which version 0.32 of this package reads: npm install @queria-io/fdl@0.32",
      );
};

const readList = async (store: Store): Promise<Listed[] | null> => {
  const text = await store.text(LIST);
  if (text === null) return null;
  const { resources } = JSON.parse(text) as { resources?: Listed[] };
  if (!Array.isArray(resources)) throw new FdlError(`${LIST} is not a version list`);
  return resources;
};

const checkLive = (v: Listed): Listed => {
  if (v["fdl:withdrawn"] !== undefined)
    throw new ExpiredError(`version ${v["fdl:version"]} is withdrawn: ${v["fdl:withdrawn"]}`);
  if (v["fdl:expired"] !== undefined)
    throw new ExpiredError(`version ${v["fdl:version"]} expired at ${v["fdl:expired"]}`);
  return v;
};

const isLive = (v: Listed) => v["fdl:withdrawn"] === undefined && v["fdl:expired"] === undefined;

/** The version in the list that rev asks for: the highest one whose data is still there */
const resolve = async (store: Store, rev: string): Promise<Listed> => {
  const wanted = asked(rev);
  const list = await readList(store);
  if (!list) throw await missing(store, LIST);
  const found = list
    .flatMap((v) => {
      const n = numbers(v["fdl:version"]);
      return n && wanted(n) ? [{ v, n }] : [];
    })
    .sort((a, b) => compare(b.n, a.n))
    .map(({ v }) => v);
  const version = found.find(isLive) ?? found[0];
  if (!version) throw new FdlError(`no version ${rev}`);
  return checkLive(version);
};

/** Reads a manifest at key, or at another place where it may be instead */
const readManifest = async (
  store: Store,
  commit: string,
  key: string,
  other?: string,
): Promise<Manifest> => {
  const text = await store.text(key);
  if (text === null) {
    if (other !== undefined) return readManifest(store, commit, other);
    throw await missing(store, key);
  }
  const manifest = JSON.parse(text) as Manifest;
  // Withdrawing a version replaces its manifest with a record of the reason
  if (manifest["fdl:withdrawn"] !== undefined)
    throw new ExpiredError(`commit ${commit} is withdrawn: ${String(manifest["fdl:withdrawn"])}`);
  if (!SCHEMA.test(manifest.$schema))
    throw new FdlError(`${key} follows ${manifest.$schema}, unknown to this reader`);
  if (manifest["fdl:commit"] !== commit)
    throw new FdlError(`${key} holds commit ${manifest["fdl:commit"]}`);
  return manifest;
};

/** Open a pinned FDL REST endpoint without consulting either package document. */
export const openCatalog = (url: string, options?: HttpOptions): Version => {
  const endpoint = new URL(url);
  const parts = endpoint.pathname.match(/^(.*\/)rest\/([^/]+)\/?$/);
  if (
    !parts ||
    !COMMIT_ID.test(parts[2]) ||
    !["http:", "https:"].includes(endpoint.protocol) ||
    endpoint.username ||
    endpoint.password ||
    endpoint.search ||
    endpoint.hash
  )
    throw new FdlError("expected a fixed rest/<commit> URL");
  endpoint.pathname = parts[1];
  const store = httpStore(endpoint.href, options);
  const commit = parts[2];
  return {
    store,
    commit,
    describe: () =>
      readManifest(store, commit, `datapackage-${commit}.json`, `commits/${commit}.json`),
  };
};

const readListed = (store: Store, listed: Listed): Version => {
  const commit = listed["fdl:commit"];
  if (!COMMIT_ID.test(commit)) throw new FdlError("invalid commit in version list");
  const key = keyOf(listed.path, LIST);
  return {
    store,
    commit,
    number: listed["fdl:version"],
    created: listed.created,
    describe: () => readManifest(store, commit, key),
  };
};

/** Reads the manifest of a commit that is not in the list, from where FDL 2.0 or a preview puts it */
const readUnlisted = async (store: Store, commit: string): Promise<Version> => {
  const manifest = await readManifest(
    store,
    commit,
    `datapackage-${commit}.json`,
    `commits/${commit}.json`,
  );
  return { store, commit, created: manifest.created, describe: async () => manifest };
};

/** Reads a commit by its ID. It may be one that is pushed and not published */
const openCommit = async (store: Store, commit: string): Promise<Version> => {
  const listed = (await readList(store))?.find((v) => v["fdl:commit"] === commit);
  return listed ? readListed(store, checkLive(listed)) : readUnlisted(store, commit);
};

/** The commit that rev names now. Throws ExpiredError when its data was deleted */
export const currentCommit = async (store: Store, rev: string): Promise<string> => {
  if (!COMMIT_ID.test(rev)) return (await resolve(store, rev))["fdl:commit"];
  const listed = (await readList(store))?.find((v) => v["fdl:commit"] === rev);
  // Only its manifest tells that a commit that is not published was withdrawn
  if (listed) checkLive(listed);
  else await readUnlisted(store, rev);
  return rev;
};

/**
 * Opens a version of the dataset: "latest", a version number ("1.4.27"), the highest version
 * compatible with one ("^1", "^1.4"), or a commit ID. Throws ExpiredError when its data was deleted
 */
export const open = async (store: Store, rev = "latest"): Promise<Version> =>
  COMMIT_ID.test(rev) ? openCommit(store, rev) : readListed(store, await resolve(store, rev));

export { tableFiles, tableNames } from "./iceberg.js";
