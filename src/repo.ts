import { openCatalog } from "./resolver.js";
import { lookupFile } from "./resource-index.js";
import type { RangeOptions } from "./transport.js";

/** A package or version could not be resolved. */
export class FdlError extends Error {}

/** The version's data expired. */
export class ExpiredError extends FdlError {}

export type Resource = {
  name: string;
  type?: string;
  path?: string | string[];
  [key: string]: unknown;
};

/** A file pinned to the resolved commit. Each read verifies its size and digest. */
export type FileResource = {
  bytes(options?: Cancellation): Promise<Uint8Array>;
  text(options?: Cancellation): Promise<string>;
  json(options?: Cancellation): Promise<unknown>;
};

export type Manifest = {
  $schema: string;
  id: string;
  name: string;
  "fdl:commit": string;
  created: string;
  resources: Resource[];
  [key: string]: unknown;
};

export type Fetch = (url: string, init?: RequestInit) => Promise<Response>;

export type Cancellation = { signal?: AbortSignal };

export type RequestOptions = Cancellation & {
  /** Handles package requests and, when connected, catalog and data reads. */
  fetch?: Fetch;

  /** Bearer token for this dataset, without the Bearer prefix. */
  token?: string;
};

export type RegistryOptions = {
  /** Base URL for owner/dataset names. Defaults to Queria. */
  registry?: string;
};

export type ResolveOptions = RequestOptions &
  RegistryOptions & {
    /** latest, a numeric version or range, or a commit ID. */
    version?: string;
  };

export type Release = {
  readonly version: string;
  readonly commit: string;
  readonly published?: string;
  readonly expired: boolean;
  readonly hash?: string;
  readonly manifestUrl: string;
};

/** A direct upstream package pinned by the publisher, not a floating version range. */
export type Dependency = {
  readonly name: string;
  readonly id: string;
  readonly url: string;
  readonly version: string;
  readonly commit: string;
  readonly hash: string;
  /** Derived candidate only. Local file dependencies have no HTTP endpoint. */
  readonly catalogUrl?: string;
};

export type Dataset = {
  readonly version: string;
  readonly commit: string;
  readonly id: string;
  readonly manifestUrl: string;
  readonly hash: string;
  /** resolve() returns a candidate. connect() omits it for packages without tables. */
  readonly catalogUrl?: string;
  /** Open a file by logical name. No request is made until the first read. */
  resource(name: string): FileResource;
  /** Read the package description separately from table data. */
  describe(options?: Cancellation): Promise<Manifest>;
  /** Read direct pins without connecting to any upstream host. */
  dependencies(options?: Cancellation): Promise<Readonly<Record<string, Dependency | undefined>>>;
};

export function datasetRoot(url: string, token?: string): string {
  // URL normalizes dot segments and backslashes. Reject these before parsing.
  if (
    !/^https?:\/\/[^/]+/i.test(url) ||
    /^https?:\/\/[^/]*@/i.test(url) ||
    /[\s\\]|%(?:2f|5c)/i.test(url) ||
    /(?:^|\/)(?:\.|%2e){1,2}(?:\/|$)/i.test(url)
  )
    throw new FdlError("invalid dataset URL");
  let root: URL;
  try {
    root = new URL(url);
  } catch {
    throw new FdlError("invalid dataset URL");
  }
  if (
    !["https:", "http:"].includes(root.protocol) ||
    root.port === "0" ||
    root.username ||
    root.password ||
    root.href.includes("?") ||
    root.href.includes("#")
  )
    throw new FdlError("expected an HTTP(S) dataset URL without credentials, query or fragment");
  if (
    token &&
    root.protocol !== "https:" &&
    !["localhost", "127.0.0.1", "[::1]"].includes(root.hostname)
  )
    throw new FdlError("Bearer tokens require HTTPS or localhost");
  return root.href.endsWith("/") ? root.href : root.href + "/";
}

// Only caller-provided references can be names. Pins and trusted roots must stay URLs.
export function packageRoot(ref: string, registry = "https://data.queria.io/datasets/") {
  if (ref.includes("://")) return { root: datasetRoot(ref) };
  const match = /^([a-z0-9_][a-z0-9_.-]*\/[a-z0-9_][a-z0-9_.-]*)(?:@([^@]+))?$/i.exec(ref);
  if (!match) throw new FdlError("expected owner/dataset or a dataset URL");
  const [, name, version] = match;
  if (version !== undefined && !COMMIT.test(version)) matches(version);
  return { root: datasetRoot(registry) + name + "/", version };
}

export function authInit(token?: string, signal?: AbortSignal): RequestInit {
  signal?.throwIfAborted();
  return { signal, redirect: "manual", headers: token ? { Authorization: "Bearer " + token } : {} };
}

type Listed = {
  legacy: boolean;
  "fdl:withdrawn"?: string;
  path: string;
  hash?: string;
  "fdl:published"?: string;
  name: string;
  "fdl:commit": string;
  "fdl:expired"?: string;
};

export const COMMIT = /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

function parts(text: string): number[] | undefined {
  const fields = text.split(".");
  if (fields.length > 3 || fields.some((n) => !/^(0|[1-9]\d*)$/.test(n))) return;
  const values = fields.map(Number);
  return values.every(Number.isSafeInteger) ? values : undefined;
}

export function numbers(text: string) {
  const v = parts(text);
  return v?.length === 3 ? v : undefined;
}

export function matches(revision: string): (v: number[]) => boolean {
  if (revision === "latest" || revision === "*") return () => true;
  const predicates = revision
    .trim()
    .split(/\s*,\s*|\s+/)
    .map((term) => {
      const [, op = "", text = ""] = /^(>=|<=|>|<|=|\^|~)?([\d.]+)$/.exec(term) ?? [];
      const range = parts(text);
      if (!range || (!op && range.length !== 3)) throw new FdlError("invalid version " + revision);
      // Caret fixes components through the first nonzero one, or all specified zeros.
      const first = range.findIndex((n) => n !== 0);
      const fixed = op === "~" ? Math.min(2, range.length) : first < 0 ? range.length : first + 1;
      return (v: number[]) => {
        let order = 0;
        for (let i = 0; i < range.length; i++) order ||= v[i] - range[i];
        switch (op) {
          case ">=":
            return order >= 0;
          case "<=":
            return order <= 0;
          case ">":
            return order > 0;
          case "<":
            return order < 0;
          case "~":
          case "^":
            return order >= 0 && range.slice(0, fixed).every((n, i) => n === v[i]);
          default:
            return order === 0;
        }
      };
    });
  return (v) => predicates.every((test) => test(v));
}

function select(list: Listed[], revision: string): Listed {
  const wanted = matches(revision);
  const found = list
    .flatMap((v) => {
      const parts = numbers(v.name);
      return parts && wanted(parts) ? [{ v, parts }] : [];
    })
    .sort((a, b) => b.parts[0] - a.parts[0] || b.parts[1] - a.parts[1] || b.parts[2] - a.parts[2]);
  const best =
    found.find(({ v }) => !v["fdl:withdrawn"] && v["fdl:expired"] === undefined) ?? found[0];
  if (!best) throw new FdlError("no version " + revision);
  return best.v;
}

export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function timestamp(value: unknown): value is string {
  if (typeof value !== "string" || !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$/.test(value))
    return false;
  const date = new Date(value);
  return Number.isFinite(date.getTime()) && date.toISOString() === value.slice(0, -1) + ".000Z";
}

function listed(row: unknown): Listed {
  if (!isRecord(row)) throw new FdlError("invalid version list");
  const legacy = "fdl:version" in row;
  const name = legacy ? row["fdl:version"] : row.name;
  const {
    path,
    hash,
    "fdl:commit": commit,
    "fdl:withdrawn": withdrawn,
    "fdl:published": published,
    "fdl:expired": expired,
  } = row;
  if (
    typeof name !== "string" ||
    !numbers(name) ||
    ("name" in row && name !== row.name) ||
    typeof commit !== "string" ||
    !COMMIT.test(commit) ||
    "fdl:expiring" in row ||
    ("fdl:catalog" in row && (!legacy || row["fdl:catalog"] !== "catalog/" + commit + "/")) ||
    (path !== "datapackage-" + commit + ".json" &&
      !(legacy && path === "commits/" + commit + ".json")) ||
    (withdrawn !== undefined &&
      (!legacy || expired !== undefined || typeof withdrawn !== "string" || !withdrawn.trim())) ||
    (hash === undefined && expired === undefined && withdrawn === undefined) ||
    (hash !== undefined && (typeof hash !== "string" || !HASH.test(hash))) ||
    (published !== undefined && !timestamp(published)) ||
    (expired !== undefined && !timestamp(expired))
  )
    throw new FdlError("invalid version list");
  return {
    legacy,
    name,
    path,
    hash,
    "fdl:commit": commit,
    "fdl:published": published,
    "fdl:expired": expired,
    "fdl:withdrawn": withdrawn,
  };
}

function isResource(value: unknown): value is Resource {
  return (
    isRecord(value) &&
    typeof value.name === "string" &&
    (value.type === undefined || typeof value.type === "string") &&
    (value.path === undefined ||
      typeof value.path === "string" ||
      (Array.isArray(value.path) && value.path.every((p) => typeof p === "string")))
  );
}

function isManifest(
  body: Record<string, unknown>,
  commit: string,
  legacy: boolean,
): body is Manifest {
  return (
    body["fdl:commit"] === commit &&
    typeof body.$schema === "string" &&
    (body.$schema.endsWith("/schemas/v2/manifest.json") ||
      (legacy && body.$schema === "https://fdl.queria.io/profiles/2/datapackage.json")) &&
    typeof body.id === "string" &&
    typeof body.name === "string" &&
    typeof body.created === "string" &&
    Array.isArray(body.resources) &&
    body.resources.every(isResource)
  );
}

function catalogUrl(root: string, commit: string) {
  return root + "rest/" + commit;
}

export const HASH = /^sha256:[0-9a-f]{64}$/;
export const UUID = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;

function localUrl(url: string) {
  if (!URL.canParse(url) || /[?#\s]/.test(url)) throw new FdlError("invalid local dependency URL");
  return url.endsWith("/") ? url : url + "/";
}

type Pin = Pick<Dependency, "id" | "version" | "commit" | "hash">;

export function checkReleases(pins: Iterable<Pin>) {
  const known = new Map<string, Pin>();
  for (const pin of pins) {
    const key = pin.id + "@" + pin.version;
    const previous = known.get(key);
    if (previous && (previous.commit !== pin.commit || previous.hash !== pin.hash))
      throw new FdlError("Conflicting dependency pins for " + key);
    known.set(key, pin);
  }
}

function dependencies(manifest: Manifest) {
  if ("fdl:dependencies" in manifest || "fdl:definitions" in manifest)
    throw new FdlError("Unsupported dependency lists");
  const pins = manifest.dependencies;
  const entries: Record<string, Dependency> = Object.create(null);
  if (pins !== undefined) {
    if (!Array.isArray(pins)) throw new FdlError("invalid dependencies");
    for (const pin of pins) {
      if (!isRecord(pin)) throw new FdlError("invalid dependency");
      const { name, id, url, version, commit, hash } = pin;
      if (
        typeof name !== "string" ||
        !/^[a-z_][a-z0-9_]*$/.test(name) ||
        typeof id !== "string" ||
        !UUID.test(id) ||
        typeof url !== "string" ||
        typeof version !== "string" ||
        !numbers(version) ||
        typeof commit !== "string" ||
        !COMMIT.test(commit) ||
        typeof hash !== "string" ||
        !HASH.test(hash)
      )
        throw new FdlError("invalid dependency pin");
      if (Object.hasOwn(entries, name)) throw new FdlError("duplicate dependency " + name);
      const local = /^file:\/\//i.test(url);
      const root = local ? localUrl(url) : datasetRoot(url);
      entries[name] = {
        name,
        id,
        url: root,
        version,
        commit,
        hash,
        ...(!local && { catalogUrl: catalogUrl(root, commit) }),
      };
    }
  }
  checkReleases(Object.values(entries));
  return entries;
}

async function versionList(
  root: string,
  { fetch: request = globalThis.fetch, token, signal }: RequestOptions,
) {
  if (token) datasetRoot(root, token);
  const response = await request(root + "datapackage.json", authInit(token, signal));
  signal?.throwIfAborted();
  if (!response.ok) throw new FdlError("HTTP " + response.status + " reading datapackage.json");
  const body: unknown = await response.json();
  signal?.throwIfAborted();
  if (!isRecord(body) || !Array.isArray(body.resources)) throw new FdlError("invalid version list");
  const { id, name } = body;
  const list = body.resources.map(listed);
  const hasOld = list.some((r) => r.legacy);
  const oldOnly = hasOld && list.every((r) => r.legacy);
  if (
    hasOld &&
    !oldOnly &&
    (body.$schema !== "https://fdl.queria.io/schemas/v2/catalog.json" ||
      body.profile !== "data-package-catalog")
  )
    throw new FdlError("invalid mixed version list");
  if ((id !== undefined || !oldOnly) && (typeof id !== "string" || !UUID.test(id)))
    throw new FdlError("invalid dataset ID");
  if (typeof name !== "string" || !name.trim()) throw new FdlError("invalid dataset name");
  const versions = new Set<string>(),
    commits = new Set<string>();
  let oldMajor = -1;
  let previous: number[] | undefined;
  for (const release of list) {
    const current = release.name.split(".").map(Number);
    if (release.legacy) {
      if (previous) throw new FdlError("legacy release after modern release");
      oldMajor = Math.max(oldMajor, current[0]);
    } else {
      if (!previous && oldMajor >= 0 && release.name !== String(oldMajor + 1) + ".0.0")
        throw new FdlError("invalid first modern release");
      if (
        previous &&
        (current[0] - previous[0] || current[1] - previous[1] || current[2] - previous[2]) <= 0
      )
        throw new FdlError("release numbers must increase");
      previous = current;
    }
    if (versions.has(release.name) || commits.has(release["fdl:commit"]))
      throw new FdlError("duplicate version or commit");
    versions.add(release.name);
    commits.add(release["fdl:commit"]);
  }
  return { id, name, list };
}

/** All releases in catalog order, including expired entries. */
export async function versions(
  ref: string,
  options: RequestOptions & RegistryOptions = {},
): Promise<Release[]> {
  const { root, version } = packageRoot(ref, options.registry);
  if (version !== undefined) throw new FdlError("versions expects an unversioned package name");
  const { list } = await versionList(root, options);
  return list.map((entry) => ({
    version: entry.name,
    commit: entry["fdl:commit"],
    published: entry["fdl:published"],
    expired: entry["fdl:expired"] !== undefined || entry["fdl:withdrawn"] !== undefined,
    hash: entry.hash,
    manifestUrl: root + entry.path,
  }));
}

async function verify(bytes: ArrayBuffer, expected: string, kind = "manifest") {
  if (!globalThis.crypto?.subtle)
    throw new FdlError(`Web Crypto is required to verify a published ${kind}`);
  const digest = await crypto.subtle.digest("SHA-256", bytes);
  const hex = Array.from(new Uint8Array(digest), (n) => n.toString(16).padStart(2, "0")).join("");
  if ("sha256:" + hex !== expected) throw new FdlError(`${kind} SHA-256 mismatch`);
}

/** Resolve a version once. A published version needs just the version list. */
export async function resolve(
  ref: string,
  options: ResolveOptions = {},
): Promise<Dataset & { readonly catalogUrl: string }> {
  return (await resolvePackage(ref, options)).dataset;
}

// Share one pinned reader between SQL and resource lookups without opening a
// catalog for manifest-only reads or retaining a previous call's signal.
export async function resolvePackage(ref: string, options: ResolveOptions & RangeOptions) {
  const { root, version: suffix } = packageRoot(ref, options.registry);
  if (suffix !== undefined && options.version !== undefined)
    throw new FdlError("choose either @version or the version option");
  const { version = suffix ?? "latest", token, fetch: request = globalThis.fetch } = options;
  const byCommit = COMMIT.test(version);
  const { list, id, name } = await versionList(root, options);
  const entry = byCommit ? list.find((v) => v["fdl:commit"] === version) : select(list, version);
  if (!entry) throw new FdlError("no version " + version);
  if (entry["fdl:withdrawn"]) throw new FdlError("version withdrawn: " + entry.name);
  if (entry["fdl:expired"] !== undefined)
    throw new ExpiredError("version expired at " + entry["fdl:expired"]);
  if (!entry.hash) throw new FdlError("missing published manifest hash");
  const { legacy, path: key, hash, "fdl:commit": commit } = entry;
  async function loadManifest(signal?: AbortSignal): Promise<Manifest> {
    const response = await request(root + key, authInit(token, signal));
    signal?.throwIfAborted();
    if (!response.ok) throw new FdlError("HTTP " + response.status + " reading " + key);
    const bytes = await response.arrayBuffer();
    signal?.throwIfAborted();
    await verify(bytes, hash);
    signal?.throwIfAborted();
    const body: unknown = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
    if (!isRecord(body)) throw new FdlError("invalid manifest for " + commit);
    if (legacy && !("id" in body)) body.id = body["fdl:id"];
    if (
      !isManifest(body, commit, legacy) ||
      "fdl:expiring" in body ||
      "fdl:withdrawn" in body ||
      "fdl:expired" in body ||
      ("fdl:id" in body && (!legacy || body["fdl:id"] !== body.id))
    )
      throw new FdlError("invalid manifest for " + commit);
    if (!UUID.test(body.id) || (id !== undefined && body.id !== id))
      throw new FdlError("dataset ID mismatch");
    if (body.name !== name) throw new FdlError("dataset name mismatch");
    return body;
  }
  let cached: Manifest | undefined;
  let pending: Promise<Manifest> | undefined;
  async function description({ signal }: Cancellation = {}) {
    signal?.throwIfAborted();
    if (cached) return cached;
    // A cancellable request must never own another caller's in-flight read.
    const manifest = await (signal
      ? loadManifest(signal)
      : (pending ??= loadManifest().finally(() => {
          pending = undefined;
        })));
    signal?.throwIfAborted();
    cached = manifest;
    return manifest;
  }

  const endpoint = catalogUrl(root, commit);
  const { coalesceRanges, prefetchMetadata } = options;
  let reader: Awaited<ReturnType<typeof openCatalog>> | undefined;
  async function catalog(signal?: AbortSignal) {
    signal?.throwIfAborted();
    return (reader ??= await openCatalog(endpoint, {
      coalesceRanges,
      prefetchMetadata,
      token,
      fetch: request,
      signal,
    }));
  }

  function resource(name: string): FileResource {
    async function bytes({ signal }: Cancellation = {}) {
      const manifest = await description({ signal });
      const matches = manifest.resources.filter((item) => item.name === name);
      if (
        !matches.length &&
        manifest.resources.some((r) => r.type === "table" && r.name === "fdl.resources")
      ) {
        const file = await lookupFile(catalog, name, signal);
        if (file) matches.push(file);
      }
      if (!matches.length) throw new FdlError(`unknown resource: ${name}`);
      if (matches.length !== 1) throw new FdlError(`ambiguous resource: ${name}`);
      const { type, path, hash, bytes: size } = matches[0]!;
      // Never send package credentials to a location chosen by a descriptor.
      if (
        type !== undefined ||
        typeof hash !== "string" ||
        !HASH.test(hash) ||
        path !== "assets/" + hash.slice(7) ||
        typeof size !== "number" ||
        !Number.isSafeInteger(size) ||
        size < 0
      )
        throw new FdlError(`invalid file resource: ${name}`);
      signal?.throwIfAborted();
      const response = await request(root + path, authInit(token, signal));
      if (response.status !== 200) throw new FdlError(`resource ${name}: HTTP ${response.status}`);
      const body = await response.arrayBuffer();
      signal?.throwIfAborted();
      if (body.byteLength !== size) throw new FdlError(`resource size mismatch: ${name}`);
      await verify(body, hash, "resource");
      signal?.throwIfAborted();
      return new Uint8Array(body);
    }
    async function text(options?: Cancellation) {
      return new TextDecoder("utf-8", { fatal: true }).decode(await bytes(options));
    }
    return { bytes, text, json: async (options) => JSON.parse(await text(options)) as unknown };
  }

  const dataset: Dataset & { readonly catalogUrl: string } = {
    id: id ?? (await description(options)).id,
    hash,
    manifestUrl: root + key,
    version: entry.name,
    commit,
    catalogUrl: endpoint,
    resource,
    describe: async (opts) => structuredClone(await description(opts)),
    dependencies: async (opts) => dependencies(await description(opts)),
  };
  return { dataset, catalog };
}
