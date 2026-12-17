import { parquetMetadata, parquetSchema, type SchemaElement } from "hyparquet";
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
    readonly code: "invalid" | "unsupported" | "access" | "integrity" | "http",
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
    for (const key of Object.keys(profile))
      if (!["profile", "dependencies", "views"].includes(key))
        invalid("Unknown fdlPackage key: " + key);
    if (profile.profile !== "0.1") unsupported("fdlPackage.profile");
    for (const [key, value] of Object.entries(profile)) {
      if (key === "profile") continue;
      if (Object.keys(object(value, key)).length) unsupported(key);
    }
  }
  const resources = descriptor.resources;
  if (!Array.isArray(resources) || !resources.length) invalid("Missing resources");
  if (resources.length !== 1) unsupported("multiple resources, including assets and indexes");
  const resource = object(resources[0], "resource");
  if (resource.type !== "table" || resource.format !== "parquet")
    unsupported("expected one Parquet table, no assets or indexes");
  if (typeof resource.schema === "string") unsupported("external Table Schema");
  const schema = resource.schema === undefined ? undefined : object(resource.schema, "schema");
  const table = label(resource.name, "resource.name");
  if (!/^[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*$/.test(table)) invalid("Invalid table name");
  const key = label(resource.path, "resource.path");
  // A conservative subset shared by URL and filesystem resolution.
  if (/(^|\/)(HEAD|refs)(\/|$)/.test(key)) unsupported("mutable ref");
  if (
    key.split("/").some((part) => !/^[a-zA-Z0-9_.-]+$/.test(part) || part === "." || part === "..")
  )
    invalid("Expected a relative package path");
  const size = resource.bytes;
  if (size !== undefined && (typeof size !== "number" || !Number.isSafeInteger(size) || size < 0))
    invalid("Invalid bytes");
  return { table, key, size, schema, hash: digest(resource.hash) };
}

function checkedMetadata(bytes: ArrayBuffer) {
  // hyparquet checks the footer, but also accepts a standalone footer as input.
  if (bytes.byteLength < 12 || new DataView(bytes).getUint32(0, true) !== 0x31524150)
    invalid("Invalid Parquet header");
  let metadata;
  let root;
  try {
    metadata = parquetMetadata(bytes);
    root = parquetSchema(metadata);
  } catch {
    invalid("Invalid Parquet metadata");
  }
  const names = root.children.map((child) => child.element.name);
  if (new Set(names).size !== names.length) invalid("Duplicate Parquet column");
  let rows = 0n;
  for (const group of metadata.row_groups) {
    if (group.columns.some((column) => column.file_path))
      unsupported("external Parquet column chunks");
    if (typeof group.num_rows !== "bigint" || group.num_rows < 0n)
      invalid("Invalid Parquet row count");
    rows += group.num_rows;
  }
  if (rows !== metadata.num_rows) invalid("Inconsistent Parquet row count");
  return { metadata, columns: root.children.map((child) => child.element) };
}

function fieldType(column: SchemaElement) {
  const logical = column.logical_type?.type;
  const converted = column.converted_type;
  if (column.type === "BYTE_ARRAY" && (logical === "STRING" || converted === "UTF8"))
    return "string";
  if (logical === "DATE" || converted === "DATE") return "date";
  if (
    logical === "TIMESTAMP" ||
    converted === "TIMESTAMP_MICROS" ||
    converted === "TIMESTAMP_MILLIS"
  )
    return "datetime";
  if (
    logical === "DECIMAL" ||
    converted === "DECIMAL" ||
    logical === "FLOAT16" ||
    column.type === "FLOAT" ||
    column.type === "DOUBLE"
  )
    return "number";
  if (column.type === "BOOLEAN") return "boolean";
  if (
    (column.type === "INT32" || column.type === "INT64") &&
    (!logical || logical === "INTEGER") &&
    (!converted || /^U?INT_(8|16|32|64)$/.test(converted))
  )
    return "integer";
  unsupported("Table Schema conversion for " + column.name);
}

function checkSchema(schema: ObjectValue, columns: SchemaElement[]) {
  const fields = schema.fields;
  if (!Array.isArray(fields)) invalid("Expected Table Schema fields");
  if (schema.fieldsMatch !== undefined && schema.fieldsMatch !== "exact")
    unsupported("fieldsMatch");
  if (columns.length !== fields.length) invalid("Table Schema column count mismatch");
  for (const [index, value] of fields.entries()) {
    const field = object(value, "field");
    const column = columns[index];
    if (field.name !== column.name) invalid("Table Schema column name or order mismatch");
    if (column.repetition_type === "REPEATED" || column.num_children)
      unsupported("nested Table Schema");
    const type = field.type === undefined ? "any" : label(field.type, "field.type");
    if (type === "any") continue;
    if (!["string", "integer", "number", "boolean", "date", "datetime"].includes(type))
      unsupported("field type: " + type);
    if (type !== fieldType(column)) invalid("Table Schema type mismatch for " + column.name);
  }
}

export async function loadPackage(
  read: (key: string) => Promise<ArrayBuffer>,
  options: PackageOptions,
  local: boolean,
) {
  const alias = label(options.alias, "alias");
  if (!/^[a-z_][a-z0-9_]*$/.test(alias)) invalid("Invalid alias");
  const publisher = label(options.publisher, "publisher");
  if (options.trustInitial !== undefined && options.descriptorHash !== undefined)
    invalid("Choose one descriptor trust option");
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
    local && expected === undefined && descriptor.version === undefined
      ? undefined
      : label(descriptor.version, "version");
  const { table, key, size, schema, hash } = tableResource(descriptor);
  const bytes = await read(key);
  if (size !== undefined && size !== bytes.byteLength)
    throw new PackageError("integrity", "Resource size mismatch");
  if ((await sha256(bytes)) !== hash) throw new PackageError("integrity", "Resource hash mismatch");
  const { metadata, columns } = checkedMetadata(bytes);
  if (schema !== undefined) checkSchema(schema, columns);
  const parquet: ParquetFile = {
    key,
    file: { byteLength: bytes.byteLength, slice: async (start, end) => bytes.slice(start, end) },
    metadata,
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
  for (const segment of url.pathname.split("/")) {
    let decoded: string;
    try {
      decoded = decodeURIComponent(segment);
    } catch {
      invalid("Invalid URL encoding");
    }
    if (/[%/\\]/.test(decoded)) invalid("Ambiguous descriptor path");
    if (decoded === "HEAD" || decoded === "refs") unsupported("mutable ref");
  }
  return loadPackage(
    async (key) => {
      const response = await fetch(new URL(key, url), { redirect: "manual", credentials: "omit" });
      if (response.status === 404) throw new NotFoundError(key);
      if (response.status !== 200) {
        const status = response.status;
        if (response.type === "opaqueredirect" || status === 0 || (status >= 300 && status < 400))
          throw new PackageError("access", "Redirect refused for " + key);
        throw new PackageError(
          status === 401 || status === 403 ? "access" : "http",
          "Cannot read " + key + " (HTTP " + status + ")",
        );
      }
      return response.arrayBuffer();
    },
    options,
    false,
  );
}
