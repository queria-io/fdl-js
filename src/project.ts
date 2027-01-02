import {
  checkReleases,
  COMMIT,
  HASH,
  UUID,
  datasetRoot,
  FdlError,
  isRecord,
  matches,
  numbers,
  type Dataset,
} from "./repo.js";

// JSON imports widen lockfileVersion to number. Validate at the boundary before any fetch.
type Document = Readonly<Record<string, unknown>>;
export type ProjectInput = (
  | { package: Document; lock?: Document }
  | { lock: Document; package?: Document }
) & {
  /** Open only these aliases. All declarations and lock entries are still validated locally. */
  only?: readonly string[];
};

export function isProject(input: object): input is ProjectInput {
  // Keep ordinary sources with aliases named "lock" or "package" working.
  return Object.entries(input).some(
    ([key, value]) =>
      (key === "package" || key === "lock") &&
      isRecord(value) &&
      ("lockfileVersion" in value ||
        "dependencies" in value ||
        "$schema" in value ||
        "fdl:dependencies" in value ||
        "fdl:definitions" in value ||
        !("url" in value || "from" in value)),
  );
}

type Source = { url: string; version: string };
export type ProjectPin = {
  manifestUrl?: string;
  id: string;
  commit: string;
  hash: string;
  version: string;
};
type ProjectSources = { sources: Record<string, Source>; pins: Map<string, ProjectPin> };

// Stored dependencies must round-trip through the CLI. Direct resolve() calls
// also accept convenience selectors like latest and abbreviated ranges.
function requirement(version: string): string {
  if (version === "*") return version;
  const terms = version.split(/ *, */);
  for (const term of terms) {
    const match = /^(>=|<=|>|<|=|\^|~)?([0-9.]+)$/.exec(term);
    if (
      !match ||
      !numbers(match[2]) ||
      (terms.length > 1 && (!match[1] || match[1] === "^" || match[1] === "~"))
    ) {
      throw new FdlError("Invalid dependency version " + version);
    }
  }
  return version;
}

function declaration(value: unknown): Source {
  if (
    isRecord(value) &&
    typeof value.url === "string" &&
    typeof value.version === "string" &&
    Object.keys(value).length === 2
  ) {
    return { url: datasetRoot(value.url), version: requirement(value.version) };
  }
  throw new FdlError(
    "Invalid dependency declaration: use {url, version} or regenerate with fdl install",
  );
}

export function projectSources(input: ProjectInput): ProjectSources {
  const { package: pkg, lock, only } = input;
  const legacy = lock?.lockfileVersion === 1;
  if (
    isRecord(pkg) &&
    (("fdl:dependencies" in pkg && (!legacy || "dependencies" in pkg)) ||
      "fdl:definitions" in pkg ||
      "definitions" in pkg)
  )
    throw new FdlError("Move all declarations to dependencies and regenerate the lockfile");
  const deps =
    legacy && pkg && "fdl:dependencies" in pkg ? pkg["fdl:dependencies"] : pkg?.dependencies;
  const entries = lock?.dependencies;
  if (
    Object.keys(input).some((key) => key !== "package" && key !== "lock" && key !== "only") ||
    ("package" in input && !isRecord(deps)) ||
    ("lock" in input &&
      ((!legacy && lock?.lockfileVersion !== 2) ||
        !isRecord(entries) ||
        Object.keys(lock ?? {}).some(
          (key) => !["$schema", "lockfileVersion", "dependencies"].includes(key),
        )))
  )
    throw new FdlError("Expected a source package or a version 1 or 2 lockfile");
  const sources: Record<string, Source> = Object.create(null);
  const pins = new Map<string, ProjectPin>();
  const declarations = isRecord(deps) ? deps : undefined;
  const locked = isRecord(entries) ? entries : undefined;
  if (declarations && locked && Object.keys(declarations).length !== Object.keys(locked).length)
    throw new FdlError("Package and lock aliases differ");
  for (const [name, value] of Object.entries(locked ?? declarations ?? {})) {
    if (!/^[a-z_][a-z0-9_]*$/.test(name) || /_(version|manifest|token)$/.test(name))
      throw new FdlError("Invalid dependency alias");
    if (!locked) {
      sources[name] = declaration(value);
      continue;
    }
    if (!isRecord(value)) throw new FdlError("Invalid lock entry: " + name);
    const { id, commit, hash, url, version } = value;
    let requested = value.requested;
    let manifestUrl: string | undefined;
    if (legacy) {
      const { path, catalog } = value;
      if (
        typeof url !== "string" ||
        typeof commit !== "string" ||
        typeof requested !== "string" ||
        (path !== "commits/" + commit + ".json" && path !== "datapackage-" + commit + ".json") ||
        ("catalog" in value && catalog !== datasetRoot(url) + "rest/" + commit)
      )
        throw new FdlError("Invalid legacy lock entry: " + name);
      manifestUrl = datasetRoot(url) + path;
      requested = { url, version: requested };
    }
    const source = declaration(requested);
    const v = typeof version === "string" && numbers(version);
    if (
      Object.keys(value).length !== (legacy ? ("catalog" in value ? 8 : 7) : 6) ||
      typeof id !== "string" ||
      !UUID.test(id) ||
      typeof hash !== "string" ||
      !HASH.test(hash) ||
      typeof commit !== "string" ||
      !COMMIT.test(commit) ||
      typeof url !== "string" ||
      datasetRoot(url) !== source.url ||
      typeof version !== "string" ||
      !v ||
      !matches(source.version)(v)
    )
      throw new FdlError("Invalid lock entry: " + name);
    if (declarations) {
      const declared = Object.hasOwn(declarations, name) ? declarations[name] : undefined;
      if (
        !isRecord(declared) ||
        Object.keys(declared).length !== 2 ||
        !isRecord(requested) ||
        // Format 1 preserved only the normalized root. Format 2 also records the original URL.
        typeof declared.url !== "string" ||
        (legacy ? source.url !== datasetRoot(declared.url) : requested.url !== declared.url) ||
        requested.version !== declared.version
      )
        throw new FdlError("Package and lock mismatch: " + name);
    }
    sources[name] = { url, version };
    pins.set(name, { id, commit, hash, version, manifestUrl });
  }
  checkReleases(pins.values());
  if (only !== undefined) {
    if (!Array.isArray(only) || !only.length || new Set(only).size !== only.length)
      throw new FdlError("Expected a nonempty list of distinct aliases in only");
    const selected: Record<string, Source> = Object.create(null);
    for (const name of only) {
      if (typeof name !== "string" || !Object.hasOwn(sources, name))
        throw new FdlError("Unknown dependency alias in only");
      selected[name] = sources[name];
    }
    return { sources: selected, pins };
  }
  return { sources, pins };
}

export function verifyPin(dataset: Dataset, pin: ProjectPin) {
  if (
    (pin.manifestUrl !== undefined && dataset.manifestUrl !== pin.manifestUrl) ||
    dataset.version !== pin.version ||
    dataset.commit !== pin.commit ||
    dataset.hash !== pin.hash ||
    dataset.id !== pin.id
  )
    throw new FdlError("Lock pin mismatch");
}
