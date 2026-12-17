import { parquetMetadata } from "hyparquet";
import type { ParquetFile } from "./parquet.js";
import { FdlError } from "./repo.js";
import { NotFoundError } from "./store.js";

export type PackageOptions = {
  alias: string;
  publisher: string;
} & (
  | { descriptorHash: string; trustInitial?: never }
  | { trustInitial: true; descriptorHash?: never }
);

export class PackageError extends FdlError {
  constructor(
    readonly code: "invalid" | "unsupported" | "access" | "integrity",
    message: string,
  ) {
    super(message);
  }
}

function invalid(message: string): never {
  throw new PackageError("invalid", message);
}

function unsupported(feature: string): never {
  throw new PackageError("unsupported", "Unsupported package feature: " + feature);
}

type ObjectValue = Record<string, unknown>;
function object(value: unknown, label: string): ObjectValue {
  if (!value || typeof value !== "object" || Array.isArray(value))
    invalid("Expected object: " + label);
  return value as ObjectValue;
}

function label(value: unknown, field: string): string {
  if (typeof value !== "string" || !value) invalid("Missing or invalid " + field);
  return value;
}

function digest(value: unknown): string {
  const hash = label(value, "hash");
  if (!/^sha256:[0-9a-f]{64}$/.test(hash)) invalid("Invalid SHA-256 digest");
  return hash;
}

async function sha256(data: ArrayBuffer) {
  const bytes = new Uint8Array(await crypto.subtle.digest("SHA-256", data));
  return "sha256:" + Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}

function parse(data: ArrayBuffer): ObjectValue {
  let text: string;
  let parsed: unknown;
  try {
    // Keep any BOM so JSON.parse refuses it.
    text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(data);
    parsed = JSON.parse(text);
  } catch {
    invalid("Invalid UTF-8 JSON descriptor");
  }
  // JSON.parse validates syntax but discards repeated keys. Scan complete strings
  // in the original JSON, decoding escapes in each key before comparing.
  const scopes: Set<string>[] = [];
  for (const match of text.matchAll(/"(?:[^"\\]|\\.)*"|[{}]/g)) {
    const token = match[0];
    if (token === "{") scopes.push(new Set());
    else if (token === "}") scopes.pop();
    else {
      let i = match.index + token.length;
      while (/\s/.test(text[i])) i++;
      if (text[i] !== ":") continue;
      const keys = scopes[scopes.length - 1];
      const key = JSON.parse(token);
      if (keys.has(key)) invalid("Duplicate JSON key: " + key);
      keys.add(key);
    }
  }
  return object(parsed, "descriptor");
}

function tableResource(descriptor: ObjectValue) {
  if ("fdlPackage" in descriptor) {
    const profile = object(descriptor.fdlPackage, "fdlPackage");
    if (profile.profile !== "0.1") unsupported("fdlPackage.profile");
    for (const [key, value] of Object.entries(profile)) {
      if (key === "profile") continue;
      if (key !== "dependencies" && key !== "views") unsupported(key);
      if (Object.keys(object(value, key)).length) unsupported(key);
    }
  }
  const resources = descriptor.resources;
  if (!Array.isArray(resources) || !resources.length) invalid("Missing resources");
  if (resources.length !== 1) unsupported("multiple resources, including assets and indexes");
  const resource = object(resources[0], "resource");
  if (resource.type !== "table" || resource.format !== "parquet")
    unsupported("expected one Parquet table, no assets or indexes");
  if ("schema" in resource) unsupported("embedded Table Schema");
  const table = label(resource.name, "resource.name");
  if (!/^[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*$/.test(table)) invalid("Invalid table name");
  const key = label(resource.path, "resource.path");
  // A conservative subset shared by URL and filesystem resolution.
  if (/^(HEAD|refs)(\/|$)/.test(key)) unsupported("mutable ref");
  if (
    key.split("/").some((part) => !/^[a-zA-Z0-9_.-]+$/.test(part) || part === "." || part === "..")
  )
    invalid("Expected a relative package path");
  const size = resource.bytes;
  if (size !== undefined && (typeof size !== "number" || !Number.isSafeInteger(size) || size < 0))
    invalid("Invalid bytes");
  return { table, key, size, hash: digest(resource.hash) };
}

export async function loadPackage(
  read: (key: string) => Promise<ArrayBuffer>,
  options: PackageOptions,
  local: boolean,
) {
  const alias = label(options.alias, "alias");
  if (!/^[a-z_][a-z0-9_]*$/.test(alias)) invalid("Invalid alias");
  const publisher = label(options.publisher, "publisher");
  const expected =
    options.trustInitial === true && options.descriptorHash === undefined
      ? undefined
      : digest(options.descriptorHash);
  const data = await read("datapackage.json");
  const descriptorHash = await sha256(data);
  if (expected !== undefined && descriptorHash !== expected)
    throw new PackageError("integrity", "Descriptor hash mismatch");
  const descriptor = parse(data);
  const name = label(descriptor.name, "name");
  const version =
    local && descriptor.version === undefined ? undefined : label(descriptor.version, "version");
  const { table, key, size, hash } = tableResource(descriptor);
  const bytes = await read(key);
  if (size !== undefined && size !== bytes.byteLength)
    throw new PackageError("integrity", "Resource size mismatch");
  if ((await sha256(bytes)) !== hash) throw new PackageError("integrity", "Resource hash mismatch");
  const parquet: ParquetFile = {
    key,
    file: { byteLength: bytes.byteLength, slice: async (start, end) => bytes.slice(start, end) },
    metadata: parquetMetadata(bytes),
  };
  return {
    publisher,
    name,
    version,
    relation: alias + "." + table,
    descriptor,
    descriptorHash,
    resourceHash: hash,
    parquet,
  };
}

/** Open a single-table FDL Package 0.1 over HTTPS. */
export async function openPackage(location: string, options: PackageOptions) {
  if (!URL.canParse(location)) invalid("Invalid descriptor URL");
  const url = new URL(location);
  if (
    url.protocol !== "https:" ||
    url.username ||
    url.password ||
    url.search ||
    url.hash ||
    !url.pathname.endsWith("/datapackage.json")
  )
    invalid("Expected an HTTPS datapackage.json URL without credentials, query or fragment");
  if (/\/(HEAD|refs)\//.test(url.pathname)) unsupported("mutable ref");
  return loadPackage(
    async (key) => {
      const response = await fetch(new URL(key, url), { redirect: "manual", credentials: "omit" });
      if (response.status === 404) throw new NotFoundError(key);
      if (response.status !== 200)
        throw new PackageError("access", "Cannot read " + key + " (HTTP " + response.status + ")");
      return response.arrayBuffer();
    },
    options,
    false,
  );
}
