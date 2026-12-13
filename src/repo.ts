// Resolve a ref to a version and list the data files of its tables, following
// https://fdl.queria.io/spec/reading. Only tables.json is read:
// the metadata is never opened
import { NotFoundError, type Store } from "./store.js";

/** The FDL major versions this reader knows */
const KNOWN_MAJOR = "0";

export class FdlError extends Error {}

/** The version is past retention or withdrawn: it has no metadata to open */
export class ExpiredError extends FdlError {}

export type Config = { fdl: string };

/** Where the data files are, under the root */
export const DATA_DIR = "tables/";

export type VersionRecord = {
  fdl: string;
  id: string;
  seq: number;
  parents: string[];
  created_at: string;
  author: { name: string; [k: string]: unknown };
  message: string;
  /** The size, sha256 and storage format of metadata.db. A record past retention may have none */
  metadata?: { bytes?: number; sha256?: string; storage?: string };
  /** The version's tables.json, at its fixed name in the version folder. A record past retention may have none */
  tables?: { bytes: number; sha256: string };
  [k: string]: unknown;
};

export type FileEntry = {
  path: string;
  rows: number;
  bytes: number;
  footer_bytes?: number;
  deletes?: { path: string; rows: number; bytes: number };
};
/** A column of a table in tables.json. id is the field_id DuckLake writes in every data file */
export type Column = {
  id: number;
  name: string;
  type: string;
  nullable: boolean;
  /** The value, as text, that rows of files written before the column was added hold */
  default?: string;
  children?: Column[];
};

/** A version's tables.json */
export type FileList = {
  tables: Record<
    string,
    {
      files: FileEntry[];
      /** The table's columns */
      columns: Column[];
      renamed_columns?: boolean;
      /** The columns that identify a row, when declared */
      primary_key?: string[];
      /** The columns that hold the sha256 of an asset, when declared */
      assets?: string[];
      /** false: the writer makes no profile for the table */
      profile?: boolean;
    }
  >;
  /** Every view alive at the snapshot, keyed schema.view */
  views?: Record<string, ViewEntry>;
  /** Each other dataset the views read, keyed by the name their SQL reads it under */
  dependencies?: Record<string, Dependency>;
};

/** Another dataset a view reads: the URL of its root and, when pinned, the version to read */
export type Dependency = { url: string; version?: string };

/** A view in tables.json */
export type ViewEntry = {
  /** The view's SQL as the metadata records it, with DuckLake's `{DUCKLAKE_CATALOG}.` removed */
  sql: string;
  /** The columns its query returns, with DuckDB's type names */
  columns?: { name: string; type: string }[];
  /** false: the writer makes no profile for the view */
  profile?: boolean;
};

/** One version of a dataset, with its tables.json */
export type Version = { config: Config; record: VersionRecord; files: FileList };

/** A data file to read: its key in the store, rows and sizes from tables.json */
export type DataFile = {
  key: string;
  rows: number;
  bytes: number;
  footerBytes?: number;
  /** The delete file that lists the positions of the file's deleted rows */
  deletes?: { key: string; rows: number; bytes: number };
  /** The table's columns, to find them in the file by field_id and fill those it lacks */
  columns?: Column[];
};

const VERSION_ID = /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

/** Whether a value is a version ID: a lower-case UUIDv7 */
export const isVersionId = (value: unknown): value is string =>
  typeof value === "string" && VERSION_ID.test(value);

const required = async (store: Store, key: string): Promise<string> => {
  const text = await store.text(key);
  if (text === null) throw new NotFoundError(key);
  return text;
};

const json = async <T>(store: Store, key: string): Promise<T> =>
  JSON.parse(await required(store, key)) as T;

const checkMajor = (fdl: string, what: string) => {
  if (fdl.split(".")[0] !== KNOWN_MAJOR)
    throw new FdlError(`${what} is FDL ${fdl}, unknown to this reader`);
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

export const readConfig = async (store: Store): Promise<Config> => {
  const raw = await json<Partial<Config>>(store, "fdl.json");
  checkMajor(String(raw.fdl), "the dataset");
  return { fdl: String(raw.fdl) };
};

/** The branch a dataset without HEAD reads by default */
const MAIN = "refs/heads/main";

/** Candidates for a short name, in Git's order (refs/<name>, refs/tags/<name>, refs/heads/<name>) */
const candidates = (rev: string): string[] =>
  rev === "HEAD" || rev.startsWith("refs/")
    ? [rev]
    : [`refs/${rev}`, `refs/tags/${rev}`, `refs/heads/${rev}`];

/**
 * The version ID that rev names: a version ID itself, "HEAD", a full ref ("refs/tags/2025-final")
 * or a short one ("main", "2025-final"). Symbolic refs ("ref: refs/heads/main") are followed.
 * A dataset without HEAD reads refs/heads/main for it. Refs change, so callers decide how long to
 * keep the answer
 */
export const resolve = async (store: Store, rev = "HEAD"): Promise<string> => {
  if (VERSION_ID.test(rev)) return rev;
  if (!safe(rev)) throw new FdlError(`no ref ${rev}`);
  const follow = async (key: string, depth: number): Promise<string | null> => {
    const text = await store.text(key);
    if (text === null) return key === "HEAD" ? follow(MAIN, depth + 1) : null;
    const value = text.trim();
    if (!value.startsWith("ref: ")) {
      if (!VERSION_ID.test(value)) throw new FdlError(`${key} does not hold a version ID`);
      return value;
    }
    if (depth > 4) throw new FdlError(`${key}: too many symbolic refs`);
    const target = value.slice(5).trim();
    if (!target.startsWith("refs/") || !safe(target))
      throw new FdlError(`${key} names a ref outside refs/: ${target}`);
    return follow(target, depth + 1);
  };
  const found = await candidates(rev).reduce<Promise<string | null>>(
    async (prev, key) => (await prev) ?? follow(key, 0),
    Promise.resolve(null),
  );
  if (!found) throw new FdlError(`no ref ${rev}`);
  return found;
};

/**
 * The branch HEAD names ("refs/heads/main"): the default branch, which readers that name no ref
 * read. A dataset without HEAD has refs/heads/main
 */
export const defaultBranch = async (store: Store): Promise<string> => {
  const text = await store.text("HEAD");
  if (text === null) return MAIN;
  const value = text.trim();
  if (!value.startsWith("ref: ")) throw new FdlError(`HEAD does not name a ref: ${value}`);
  const target = value.slice(5).trim();
  if (!target.startsWith("refs/heads/") || !safe(target))
    throw new FdlError(`HEAD names no branch: ${target}`);
  return target;
};

/** A version's record, and whether it is past retention or withdrawn */
export type RecordEntry = { record: VersionRecord; expired: boolean };

/**
 * Reads a version's record (version.json), which stays after the version expires: unlike
 * readVersion, an expired version is read too, and tables.json is not. A parent that is not a
 * version ID is refused, since it becomes part of a path
 */
export const readRecord = async (store: Store, id: string): Promise<RecordEntry> => {
  if (!isVersionId(id)) throw new FdlError(`not a version ID: ${id}`);
  const dir = `versions/${id}/`;
  const [text, expired] = await Promise.all([
    store.text(dir + "version.json"),
    store.text(dir + "expired.json"),
  ]);
  if (text === null)
    throw expired === null
      ? new NotFoundError(dir + "version.json")
      : new ExpiredError(`version ${id} is withdrawn and has no version.json`);
  const record = JSON.parse(text) as VersionRecord;
  if (record.id !== id) throw new FdlError(`${dir}version.json holds ${record.id}`);
  checkMajor(String(record.fdl), `version ${id}`);
  if (!Array.isArray(record.parents) || !record.parents.every(isVersionId))
    throw new FdlError(`version ${id} has a parent that is not a version ID`);
  return { record, expired: expired !== null };
};

/** Reads a version: checks its record and expiry, and reads its tables.json */
export const readVersion = async (store: Store, id: string, config?: Config): Promise<Version> => {
  // The ID becomes part of a path
  if (!isVersionId(id)) throw new FdlError(`not a version ID: ${id}`);
  const dir = `versions/${id}/`;
  const [cfg, text, expired] = await Promise.all([
    config ?? readConfig(store),
    store.text(dir + "version.json"),
    store.text(dir + "expired.json"),
  ]);
  // A withdrawn version may have lost its version.json, so expiry is checked first
  if (expired !== null) throw new ExpiredError(`version ${id} is past retention or withdrawn`);
  if (text === null) throw new NotFoundError(dir + "version.json");
  const record = JSON.parse(text) as VersionRecord;
  if (record.id !== id) throw new FdlError(`${dir}version.json holds ${record.id}`);
  checkMajor(String(record.fdl), `version ${id}`);
  // The files of a version have fixed names; the record's `path` is not read
  const files = await store.text(dir + "tables.json");
  if (files === null) throw new FdlError(`version ${id} has no tables.json`);
  return { config: cfg, record, files: JSON.parse(files) as FileList };
};

/** Resolves rev and reads the version it names */
export const open = async (store: Store, rev = "HEAD"): Promise<Version> => {
  const [config, id] = await Promise.all([readConfig(store), resolve(store, rev)]);
  return readVersion(store, id, config);
};

/** The names (schema.table) of the version's tables */
export const tableNames = (version: Version): string[] => Object.keys(version.files.tables);

/** The names (schema.view) of the version's views */
export const viewNames = (version: Version): string[] => Object.keys(version.files.views ?? {});

/** A view (schema.view): its SQL and columns, or undefined when the version does not list it */
export const viewOf = (version: Version, view: string): ViewEntry | undefined => {
  const views = version.files.views;
  return views && Object.hasOwn(views, view) ? views[view] : undefined;
};

/**
 * The data files of a table (schema.table), or undefined when the version has no such table.
 * Each carries its delete file and the table's columns, so openParquet and readRows leave out
 * deleted rows and find renamed columns by field_id
 */
export const tableFiles = (
  version: Pick<Version, "config" | "files">,
  table: string,
): DataFile[] | undefined => {
  const { tables } = version.files;
  const entry = Object.hasOwn(tables, table) ? tables[table] : undefined;
  if (!entry) return undefined;
  const key = (path: string) => {
    if (!safe(path)) throw new FdlError(`${table} names a file outside the dataset: ${path}`);
    return DATA_DIR + path;
  };
  return entry.files.map((f) => ({
    key: key(f.path),
    rows: f.rows,
    bytes: f.bytes,
    ...(f.footer_bytes !== undefined ? { footerBytes: f.footer_bytes } : {}),
    ...(f.deletes
      ? { deletes: { key: key(f.deletes.path), rows: f.deletes.rows, bytes: f.deletes.bytes } }
      : {}),
    columns: entry.columns,
  }));
};

/** A ref opened for a long-running reader, like an Iceberg table: it keeps a version until refreshed */
export type Ref = {
  /** The version the ref named when last read. The first call reads it */
  current: () => Promise<Version>;
  /**
   * Reads the ref again and, only when it moved, the version it names. One refresh runs at a time.
   * When it fails, current keeps the last version
   */
  refresh: () => Promise<void>;
};

/** How long a refresh may run before another one is allowed (see openRef) */
const REFRESH_TIMEOUT_MS = 60_000;

/**
 * Opens ref for reading again and again. A reader answers with current() at once and passes
 * refresh() to ctx.waitUntil (Workers), so it sees a moved ref without waiting for it.
 *
 * Only finished reads are kept and shared. On Workers, a Promise started by one request never
 * settles in another once the first request ends (a client that cancels, for example), so a read
 * still in flight is never handed to a second caller: callers that come before the first read
 * finishes each read the ref themselves, and a refresh() while one is running does nothing (unless
 * that one has run for over a minute: its request may have been cut off, so it would never end).
 */
export const openRef = (store: Store, ref = "HEAD"): Ref => {
  let kept: { id: string; version: Version } | null = null;
  /** When the running refresh started. A refresh whose request was cut off never ends, so it is given up after a while */
  let refreshing: number | null = null;
  const read = async () => {
    const id = await resolve(store, ref);
    const last = kept;
    const next = last?.id === id ? last : { id, version: await readVersion(store, id) };
    kept = next;
    return next;
  };
  const current = async () => (kept ?? (await read())).version;
  const refresh = async () => {
    if (refreshing !== null && Date.now() - refreshing < REFRESH_TIMEOUT_MS) return;
    const started = Date.now();
    refreshing = started;
    try {
      await read();
    } finally {
      if (refreshing === started) refreshing = null;
    }
  };
  return { current, refresh };
};
