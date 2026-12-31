/** A package or version could not be resolved. */
export class FdlError extends Error {}

/** The version's data expired or was withdrawn. */
export class ExpiredError extends FdlError {}

export type Resource = {
  name: string;
  type?: string;
  path?: string | string[];
  [key: string]: unknown;
};

export type Manifest = {
  $schema: string;
  id?: string;
  name: string;
  "fdl:commit": string;
  created: string;
  resources: Resource[];
  [key: string]: unknown;
};

export type Fetch = (url: string, init?: RequestInit) => Promise<Response>;

export type ResolveOptions = {
  /** Used only for the version list and package description. */
  fetch?: Fetch;
  /** latest (default), an exact version, an FDL caret range or a commit ID. */
  version?: string;
  /** Bearer token for this dataset, without the Bearer prefix. */
  token?: string;
};

/** A direct upstream package pinned by the publisher, not a floating version range. */
export type Dependency = {
  readonly name: string;
  readonly id: string;
  readonly url: string;
  readonly version: string;
  readonly commit: string;
  readonly hash: string;
  readonly catalogUrl: string;
};

export type Dataset = {
  /** Undefined for unpublished commits. */
  readonly version: string | undefined;
  readonly commit: string;
  /** Iceberg REST catalog pinned to this commit. */
  readonly catalogUrl: string;
  /** Read the package description separately from table data. */
  describe(): Promise<Manifest>;
  /** Read direct pins without connecting to any upstream host. */
  dependencies(): Promise<Readonly<Record<string, Dependency | undefined>>>;
};

export function datasetRoot(url: string): string {
  let root: URL;
  try {
    root = new URL(url);
  } catch {
    throw new FdlError("invalid dataset URL");
  }
  if (
    !["https:", "http:"].includes(root.protocol) ||
    root.username ||
    root.password ||
    root.href.includes("?") ||
    root.href.includes("#")
  )
    throw new FdlError("expected an HTTP(S) dataset URL without credentials, query or fragment");
  return root.href.endsWith("/") ? root.href : root.href + "/";
}

export function authInit(token?: string): RequestInit {
  return { redirect: "error", headers: token ? { Authorization: "Bearer " + token } : {} };
}

type Listed = {
  path?: string;
  "fdl:version": string;
  "fdl:commit": string;
  "fdl:expired"?: string;
  "fdl:withdrawn"?: string;
};

const COMMIT = /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

function numbers(version: string): number[] | undefined {
  if (!/^\d+\.\d+\.\d+$/.test(version)) return;
  const parts = version.split(".").map(Number);
  return parts.every(Number.isSafeInteger) ? parts : undefined;
}

const compare = (a: number[], b: number[]) =>
  a.reduce((order, n, i) => order || n - (b[i] ?? 0), 0);

function matches(revision: string): (v: number[]) => boolean {
  if (revision === "latest") return () => true;
  const exact = numbers(revision);
  if (exact) return (v) => compare(v, exact) === 0;
  // FDL caret ranges stay in the requested major, with omitted parts filled by zero.
  const range = /^\^(\d+(?:\.\d+){0,2})$/.exec(revision)?.[1]?.split(".").map(Number);
  if (!range?.every(Number.isSafeInteger)) throw new FdlError("invalid version " + revision);
  const min = [...range, 0, 0].slice(0, 3);
  return (v) => v[0] === min[0] && compare(v, min) >= 0;
}

function select(list: Listed[], revision: string): Listed {
  const wanted = matches(revision);
  const found = list
    .flatMap((v) => {
      const parts = numbers(v["fdl:version"]);
      return parts && wanted(parts) ? [{ v, parts }] : [];
    })
    .sort((a, b) => compare(b.parts, a.parts));
  const best =
    found.find(({ v }) => v["fdl:withdrawn"] === undefined && v["fdl:expired"] === undefined) ??
    found[0];
  if (!best) throw new FdlError("no version " + revision);
  return best.v;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isListed(value: unknown): value is Listed {
  return (
    isRecord(value) &&
    typeof value["fdl:version"] === "string" &&
    typeof value["fdl:commit"] === "string" &&
    (value.path === undefined || typeof value.path === "string") &&
    (value["fdl:withdrawn"] === undefined || typeof value["fdl:withdrawn"] === "string") &&
    (value["fdl:expired"] === undefined || typeof value["fdl:expired"] === "string")
  );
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

function isManifest(body: Record<string, unknown>, commit: string): body is Manifest {
  return (
    body["fdl:commit"] === commit &&
    typeof body.$schema === "string" &&
    (body.$schema.endsWith("/schemas/v2/manifest.json") ||
      body.$schema.endsWith("/profiles/2/datapackage.json")) &&
    (body.id === undefined || typeof body.id === "string") &&
    typeof body.name === "string" &&
    typeof body.created === "string" &&
    Array.isArray(body.resources) &&
    body.resources.every(isResource)
  );
}

function catalogUrl(root: string, commit: string) {
  return root + "rest/" + commit;
}

const UUID = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;

function dependencies(manifest: Manifest) {
  const pins = manifest["fdl:dependencies"];
  const entries: Record<string, Dependency> = Object.create(null);
  if (pins !== undefined) {
    if (!Array.isArray(pins)) throw new FdlError("invalid fdl:dependencies");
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
        !/^sha256:[0-9a-f]{64}$/.test(hash)
      )
        throw new FdlError("invalid dependency pin");
      if (Object.hasOwn(entries, name)) throw new FdlError("duplicate dependency " + name);
      const root = datasetRoot(url);
      entries[name] = {
        name,
        id,
        url: root,
        version,
        commit,
        hash,
        catalogUrl: catalogUrl(root, commit),
      };
    }
  }
  return entries;
}

/** Resolve a version once. A published version needs just the version list. */
export async function resolve(
  url: string,
  { version = "latest", token, fetch: request = globalThis.fetch }: ResolveOptions = {},
): Promise<Dataset> {
  const root = datasetRoot(url);
  async function documentAt(key: string) {
    const response = await request(root + key, authInit(token));
    if (response.status === 404) return;
    if (!response.ok) throw new FdlError("HTTP " + response.status + " reading " + key);
    const body: unknown = await response.json();
    if (!isRecord(body)) throw new FdlError("invalid " + key);
    return body;
  }

  const catalog = await documentAt("datapackage.json");
  const list = catalog ? catalog.resources : [];
  if (!Array.isArray(list) || !list.every(isListed)) throw new FdlError("invalid version list");
  const entry = COMMIT.test(version)
    ? list.find((v) => v["fdl:commit"] === version)
    : select(list, version);
  if (entry?.["fdl:withdrawn"] !== undefined)
    throw new ExpiredError("version withdrawn: " + entry["fdl:withdrawn"]);
  if (entry?.["fdl:expired"] !== undefined)
    throw new ExpiredError("version expired at " + entry["fdl:expired"]);
  const commit = entry?.["fdl:commit"] ?? version;
  if (!COMMIT.test(commit)) throw new FdlError("invalid commit in version list");

  async function loadManifest(): Promise<Manifest> {
    // Only accept the two known paths for this ID, never arbitrary URLs from JSON.
    const current = "datapackage-" + commit + ".json";
    const legacy = "commits/" + commit + ".json";
    const key = entry?.path === legacy ? legacy : current;
    const body = (await documentAt(key)) ?? (await documentAt(key === legacy ? current : legacy));
    if (!body) throw new FdlError("missing " + key);
    if (body["fdl:withdrawn"] !== undefined)
      throw new ExpiredError("commit withdrawn: " + String(body["fdl:withdrawn"]));
    if (body["fdl:expired"] !== undefined)
      throw new ExpiredError("commit expired: " + String(body["fdl:expired"]));
    if (!isManifest(body, commit)) throw new FdlError("invalid manifest for " + commit);
    return body;
  }

  // Only the description can confirm that an unpublished commit exists and is live.
  let pending: Promise<Manifest> | undefined;
  function description() {
    return (pending ??= loadManifest().catch((error: unknown) => {
      pending = undefined;
      throw error;
    }));
  }
  if (!entry) await description();
  return {
    version: entry?.["fdl:version"],
    commit,
    catalogUrl: catalogUrl(root, commit),
    describe: async () => structuredClone(await description()),
    dependencies: async () => dependencies(await description()),
  };
}
