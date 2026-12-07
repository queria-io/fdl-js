// Copy the version the default branch holds, and the files it reads, from a dataset served over HTTP to a
// bucket of your own, following https://fdl.queria.io/guides/mirrors. The copy is for readers like fdl-js:
// data files, the version's version.json, tables.json and metadata.db, fdl.json, HEAD and the default branch.
// Requests to the origin are spaced out so that a copy stays under a host's rate limit
import { createHash } from "node:crypto";
import { type AssetValues, readAssetValues } from "./maintain.js";
import {
  FdlError,
  type Version,
  defaultBranch,
  readConfig,
  readVersion,
  resolve,
  tableFiles,
} from "./repo.js";
import { httpStore } from "./store.js";

/** Where the copy goes. Keys are the dataset's layout paths (data/…, versions/<ID>/…, HEAD) */
export type Sink = {
  /** The object's size in bytes, or null when it is missing */
  size: (key: string) => Promise<number | null>;
  put: (key: string, body: Uint8Array | ReadableStream<Uint8Array>, size: number) => Promise<void>;
  /** Keys under a prefix. Needed only for prune */
  list?: (prefix: string) => Promise<string[]>;
  delete?: (keys: string[]) => Promise<void>;
};

export type MirrorOptions = {
  /** Requests to the origin per minute, one per data file or metadata file (default 200) */
  perMinute?: number;
  /** Files copied at the same time (default 4) */
  concurrency?: number;
  /** Delete files in the copy that the copied version does not read */
  prune?: boolean;
  /** Reads the values of a table's asset columns (default: reads the Parquet files over HTTP) */
  assetValues?: AssetValues;
  fetch?: typeof fetch;
  log?: (line: string) => void;
};

export type MirrorResult = {
  version: string;
  copied: string[];
  skipped: number;
  deleted: string[];
};

/** The most one PUT takes in R2 and S3 (5 GiB) */
const MAX_PUT = 5 * 1024 ** 3;

const SHA256 = /^[0-9a-f]{64}$/;

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

/** A fetch that starts at most perMinute requests a minute, and waits and retries on 429 and 5xx */
const spaced = (f: typeof fetch, perMinute: number): typeof fetch => {
  const gap = 60_000 / perMinute;
  let next = Date.now();
  const slot = async () => {
    const at = Math.max(next, Date.now());
    next = at + gap;
    await sleep(at - Date.now());
  };
  const send = async (
    input: Parameters<typeof fetch>[0],
    init: RequestInit | undefined,
    left: number,
  ): Promise<Response> => {
    await slot();
    const res = await f(input, init).catch((e: unknown) => (left > 0 ? null : Promise.reject(e)));
    if (res && res.status !== 429 && res.status < 500) return res;
    if (left === 0 && res) return res;
    const wait = Number(res?.headers.get("retry-after")) * 1000 || 5_000 * (6 - left);
    await res?.body?.cancel();
    await sleep(wait);
    return send(input, init, left - 1);
  };
  return (input, init) => send(input, init, 5);
};

const sha256 = (bytes: Uint8Array) => createHash("sha256").update(bytes).digest("hex");

const chunks = <T>(items: T[], size: number): T[][] =>
  Array.from({ length: Math.ceil(items.length / size) }, (_, i) =>
    items.slice(i * size, (i + 1) * size),
  );

/** Data files and delete files of every table in the version, with their sizes */
export const filesOf = (version: Version): Map<string, number> =>
  new Map(
    Object.keys(version.files.tables).flatMap((table) =>
      (tableFiles(version, table) ?? []).flatMap((f) => [
        [f.key, f.bytes] as const,
        ...(f.deletes ? [[f.deletes.key, f.deletes.bytes] as const] : []),
      ]),
    ),
  );

/** Copies the origin's default branch to the sink. Run it again to follow the origin; what is there is skipped */
export const mirror = async (
  origin: string,
  sink: Sink,
  {
    perMinute = 200,
    concurrency = 4,
    prune = false,
    assetValues = readAssetValues,
    fetch: base = fetch,
    log = () => {},
  }: MirrorOptions = {},
): Promise<MirrorResult> => {
  const root = origin.endsWith("/") ? origin : `${origin}/`;
  const f = spaced(base, perMinute);
  const store = httpStore(root, { fetch: f });
  const [config, id, branch, headText] = await Promise.all([
    readConfig(store),
    resolve(store),
    defaultBranch(store),
    store.text("HEAD"),
  ]);
  const version = await readVersion(store, id, config);
  const read = async (key: string): Promise<Uint8Array | null> => {
    const res = await f(root + key);
    if (res.status === 404) return null;
    if (!res.ok) throw new Error(`${res.status} ${root}${key}`);
    return new Uint8Array(await res.arrayBuffer());
  };
  const required = async (key: string): Promise<Uint8Array> => {
    const bytes = await read(key);
    if (!bytes) throw new Error(`404 ${root}${key}`);
    return bytes;
  };
  const copied: string[] = [];
  /** Copies a file the sink lacks. A file whose size tables.json gives is also copied again when the size differs; an asset is named by its sha256, so it is there or not */
  const copy = async (key: string, bytes?: number): Promise<void> => {
    const there = await sink.size(key);
    if (bytes === undefined ? there !== null : there === bytes) return;
    const res = await f(root + key);
    if (!res.ok || !res.body) throw new Error(`${res.status} ${root}${key}`);
    if (res.headers.get("content-encoding"))
      throw new Error(
        `${root}${key} is served with content-encoding, so its length is not the file's`,
      );
    const length = Number(res.headers.get("content-length"));
    if (!Number.isFinite(length)) throw new Error(`no content-length for ${root}${key}`);
    if (bytes !== undefined && length !== bytes)
      throw new Error(`${key} is ${length} bytes, tables.json says ${bytes}`);
    if (length > MAX_PUT) throw new Error(`${key} is ${length} bytes, more than one upload takes`);
    await sink.put(key, res.body, length);
    copied.push(key);
    log(`copied ${key} (${length} bytes)`);
  };

  // The same order a push writes, so a reader of the copy never follows a ref to a version that is not all there:
  // data files, the version's files (version.json last), fdl.json, then the refs
  const data = filesOf(version);
  // The assets the rows of the asset columns point at (assets/<sha256>)
  const declared = Object.entries(version.files.tables).flatMap(([table, t]) =>
    t.assets?.length ? [{ table, columns: t.assets }] : [],
  );
  const assets = [
    ...new Set(
      (
        await Promise.all(
          declared.map(({ table, columns }) =>
            assetValues(store, { id, config, files: version.files }, table, columns),
          ),
        )
      )
        .flat()
        .filter((v): v is string => typeof v === "string" && SHA256.test(v))
        .map((v) => `assets/${v}`),
    ),
  ];
  const wanted: [string, number | undefined][] = [
    ...data,
    ...assets.map((k) => [k, undefined] as [string, number | undefined]),
  ];
  await chunks(wanted, concurrency).reduce(
    (done, group) =>
      done.then(() => Promise.all(group.map(([key, bytes]) => copy(key, bytes))).then(() => {})),
    Promise.resolve(),
  );

  const dir = `versions/${id}/`;
  const put = async (key: string, bytes: Uint8Array, expected?: string) => {
    if (expected && sha256(bytes) !== expected) throw new Error(`${key} does not match its sha256`);
    await sink.put(key, bytes, bytes.length);
    copied.push(key);
    log(`copied ${key}`);
  };
  const tables = await required(`${dir}tables.json`);
  await put(`${dir}tables.json`, tables, version.record.tables?.sha256);
  // metadata.db is for readers that open it with DuckDB; the readers this copy is for do not need it
  const metadata = await read(`${dir}metadata.db`);
  if (metadata) await put(`${dir}metadata.db`, metadata, version.record.metadata?.sha256);
  await put(`${dir}version.json`, await required(`${dir}version.json`));
  await put("fdl.json", await required("fdl.json"));
  const text = (s: string) => new TextEncoder().encode(s);
  await put(branch, text(`${id}\n`));
  await put("HEAD", text(headText ?? `ref: ${branch}\n`));

  const deleted = prune
    ? await prunedKeys(sink, new Set(wanted.map(([key]) => key)), config.data_dir, id)
    : [];
  return {
    version: id,
    copied,
    skipped: wanted.length - copied.filter((k) => wanted.some(([key]) => key === k)).length,
    deleted,
  };
};

const prunedKeys = async (
  sink: Sink,
  wanted: Set<string>,
  dataDir: string,
  id: string,
): Promise<string[]> => {
  if (!sink.list || !sink.delete)
    throw new FdlError("the destination cannot list and delete, so it cannot prune");
  const [stale, assets, versions] = await Promise.all([
    sink.list(dataDir),
    sink.list("assets/"),
    sink.list("versions/"),
  ]);
  const keys = [
    ...[...stale, ...assets].filter((k) => !wanted.has(k)),
    ...versions.filter((k) => !k.startsWith(`versions/${id}/`)),
  ];
  await chunks(keys, 16).reduce(
    (done, group) => done.then(() => sink.delete!(group)),
    Promise.resolve(),
  );
  return keys;
};
