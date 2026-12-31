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

export type ResolveOptions = {
  /** latest (default), an exact version, an FDL caret range or a commit ID. */
  version?: string;
  /** Bearer token for this dataset, without the Bearer prefix. */
  token?: string;
};

export type Dataset = {
  /** Undefined for unpublished commits. */
  readonly version: string | undefined;
  readonly commit: string;
  /** Iceberg REST catalog pinned to this commit. */
  readonly catalogUrl: string;
  /** Read the package description separately from table data. */
  describe(): Promise<Manifest>;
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

const compare = (a: number[], b: number[]) => a.reduce((order, n, i) => order || n - b[i]!, 0);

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

async function documentAt(
  root: string,
  key: string,
  token?: string,
): Promise<Record<string, unknown> | undefined> {
  const response = await fetch(root + key, authInit(token));
  if (response.status === 404) return;
  if (!response.ok) throw new FdlError("HTTP " + response.status + " reading " + key);
  const body: unknown = await response.json();
  if (!body || typeof body !== "object" || Array.isArray(body))
    throw new FdlError("invalid " + key);
  return body as Record<string, unknown>;
}

/** Resolve a version once. A published version needs just the version list. */
export async function resolve(
  url: string,
  { version = "latest", token }: ResolveOptions = {},
): Promise<Dataset> {
  const root = datasetRoot(url);
  const catalog = await documentAt(root, "datapackage.json", token);
  if (
    catalog &&
    (!Array.isArray(catalog.resources) ||
      !catalog.resources.every(
        (v) => v && typeof v["fdl:version"] === "string" && typeof v["fdl:commit"] === "string",
      ))
  )
    throw new FdlError("invalid version list");
  const list = (catalog?.resources ?? []) as Listed[];
  const entry = COMMIT.test(version)
    ? list.find((v) => v["fdl:commit"] === version)
    : select(list, version);
  if (entry?.["fdl:withdrawn"] !== undefined)
    throw new ExpiredError("version withdrawn: " + entry["fdl:withdrawn"]);
  if (entry?.["fdl:expired"] !== undefined)
    throw new ExpiredError("version expired at " + entry["fdl:expired"]);
  const commit = entry?.["fdl:commit"] ?? version;
  if (!COMMIT.test(commit)) throw new FdlError("invalid commit in version list");

  async function describe(): Promise<Manifest> {
    // Derive the canonical key from the validated ID. Never send credentials to a path from JSON.
    const key = "datapackage-" + commit + ".json";
    const body = await documentAt(root, key, token);
    if (!body) throw new FdlError("missing " + key);
    if (body["fdl:withdrawn"] !== undefined)
      throw new ExpiredError("commit withdrawn: " + String(body["fdl:withdrawn"]));
    if (
      body["fdl:commit"] !== commit ||
      typeof body.$schema !== "string" ||
      !body.$schema.endsWith("/schemas/v2/manifest.json") ||
      !Array.isArray(body.resources)
    )
      throw new FdlError("invalid manifest for " + commit);
    return body as Manifest;
  }

  // Only the description can confirm that an unpublished commit exists and is live.
  const unlisted = entry ? undefined : await describe();
  return {
    version: entry?.["fdl:version"],
    commit,
    catalogUrl: root + "rest/" + commit,
    describe: unlisted ? async () => unlisted : describe,
  };
}
