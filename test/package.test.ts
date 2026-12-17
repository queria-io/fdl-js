import { createHash } from "node:crypto";
import {
  mkdir,
  mkdtemp,
  readFile,
  readdir,
  rename,
  rm,
  symlink,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, expect, test, vi } from "vitest";
import { PackageError, open, openPackage, readRows, readWhere } from "../src/index.js";
import { fileStore, openLocalPackage } from "../src/node.js";

const dir = "test/fixture/repo/tables/geo/town";
const data = await readFile(
  join(
    dir,
    (await readdir(dir)).find((name) => name.endsWith(".parquet"))!,
  ),
);
const hash = (v: string | Uint8Array) => "sha256:" + createHash("sha256").update(v).digest("hex");
const resource = {
  name: "geo.town",
  type: "table",
  format: "parquet",
  path: "town.parquet",
  bytes: data.length,
  hash: hash(data),
};
const descriptor = { name: "towns", version: "1", resources: [resource] };
const json = JSON.stringify(descriptor);
const options = { publisher: "example.org", alias: "places", trustInitial: true } as const;
const url = "https://example.org/1/datapackage.json";
function remote(text = json, body: BodyInit = new Uint8Array(data)) {
  const get = vi
    .fn()
    .mockResolvedValueOnce(new Response(text))
    .mockResolvedValueOnce(new Response(body));
  vi.stubGlobal("fetch", get);
  return get;
}
afterEach(() => {
  vi.unstubAllGlobals();
});

test("HTTPS verifies both objects and reads only the verified copy", async () => {
  const get = remote();
  const result = await openPackage(url, {
    publisher: "example.org",
    alias: "places",
    descriptorHash: hash(json),
  });
  expect(result).toMatchObject({
    relation: "places.geo.town",
    name: "towns",
    version: "1",
    descriptorHash: hash(json),
    resourceHash: resource.hash,
  });
  expect(await readRows(result.parquet, { rowEnd: 2 })).toEqual([
    { lg_code: "000000", n: 0n, name: "town 0" },
    { lg_code: "000000", n: 1n, name: "town 1" },
  ]);
  expect(await readWhere(result.parquet, "lg_code", "000000")).toHaveLength(1000);
  expect(get).toHaveBeenCalledTimes(2);
  expect(get).toHaveBeenLastCalledWith(new URL("town.parquet", url), {
    credentials: "omit",
    redirect: "manual",
  });
});

test("local authoring, explicit selection and symlink containment", async () => {
  const root = await mkdtemp(join(tmpdir(), "fdl-package-"));
  try {
    const path = join(root, "datapackage.json");
    await writeFile(path, JSON.stringify({ ...descriptor, version: undefined }));
    await writeFile(join(root, resource.path), data);
    await expect(open(fileStore(root))).rejects.toThrow();
    const result = await openLocalPackage(path, { ...options, alias: "other" });
    expect(result.version).toBeUndefined();
    await expect(
      openLocalPackage(path, {
        alias: options.alias,
        publisher: options.publisher,
        descriptorHash: result.descriptorHash,
      }),
    ).rejects.toMatchObject({ code: "invalid" });
    expect(result.relation).toBe("other.geo.town");
    expect(await readRows(result.parquet, { rowEnd: 1 })).toHaveLength(1);
    await symlink(join(process.cwd(), dir, (await readdir(dir))[0]), join(root, "link"));
    await writeFile(
      path,
      JSON.stringify({ ...descriptor, resources: [{ ...resource, path: "link" }] }),
    );
    await expect(openLocalPackage(path, options)).rejects.toMatchObject({ code: "access" });
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test.each([
  { fdlPackage: { profile: "0.1", dependencies: { other: {} } } },
  { fdlPackage: { profile: "0.1", views: { "main.v": {} } } },
  { fdlPackage: { profile: "0.2" } },
  { resources: [resource, { name: "index" }] },
  { resources: [{ ...resource, type: undefined }] },
  { resources: [{ ...resource, schema: "schema.json" }] },
])("rejects unsupported features before fetching data %j", async (patch) => {
  const get = remote(JSON.stringify({ ...descriptor, ...patch }));
  await expect(openPackage(url, options)).rejects.toMatchObject({ code: "unsupported" });
  expect(get).toHaveBeenCalledTimes(1);
});

test.each([
  "../a",
  "a/../../b",
  "%252e%252e/a",
  "/a",
  "a\\b",
  "https://other.org/file",
  "a?token=x",
  "refs/heads/main",
])("rejects path %s", async (path) => {
  const get = remote(JSON.stringify({ ...descriptor, resources: [{ ...resource, path }] }));
  await expect(openPackage(url, options)).rejects.toThrow();
  expect(get).toHaveBeenCalledTimes(1);
});

test.each([
  "\ufeff" + json,
  json.replace('"name"', '"na\\u006de":"other","name"'),
  json.replace("geo.town", "bad"),
  JSON.stringify({ ...descriptor, fdlPackage: { profile: "0.1", indexes: {} } }),
  json.replace(resource.hash, "bad"),
  JSON.stringify({ ...descriptor, resources: [{ ...resource, schema: {} }] }),
  JSON.stringify({ ...descriptor, version: undefined }),
])("invalid descriptor %#", async (text) => {
  remote(text);
  await expect(openPackage(url, options)).rejects.toMatchObject({ code: "invalid" });
});

test("checks hashes before parsing and checks byte count", async () => {
  remote("{");
  await expect(
    openPackage(url, { alias: "places", publisher: "example.org", descriptorHash: hash(json) }),
  ).rejects.toThrow("Descriptor hash");
  remote(json, new Uint8Array(data.length));
  await expect(openPackage(url, options)).rejects.toThrow("Resource hash");
  remote(json, "short");
  await expect(openPackage(url, options)).rejects.toThrow("Resource size");
});

test("rejects insecure locations and redirects", async () => {
  const get = vi.fn().mockResolvedValue(new Response(null, { status: 302 }));
  vi.stubGlobal("fetch", get);
  for (const location of [
    url.replace("https", "http"),
    url + "?token=x",
    url.replace("example", "user@example"),
  ])
    await expect(openPackage(location, options)).rejects.toMatchObject({ code: "invalid" });
  expect(get).not.toHaveBeenCalled();
  await expect(openPackage(url, options)).rejects.toMatchObject({ code: "access" });
});

test("accepts empty maps and preserves metadata", async () => {
  const description = "Postal codes";
  const fdlPackage = { profile: "0.1", dependencies: {}, views: {} };
  remote(JSON.stringify({ ...descriptor, description, fdlPackage }));
  const result = await openPackage(url, options);
  expect(result.descriptor).toMatchObject({ description, fdlPackage });
});

test("refuses missing trust and mutable refs before network access", async () => {
  const get = remote();
  // @ts-expect-error JavaScript callers can omit the trust decision.
  await expect(openPackage(url, { publisher: "example.org", alias: "places" })).rejects.toThrow(
    "hash",
  );
  await expect(openPackage(url.replace("/1/", "/refs/heads/main/"), options)).rejects.toThrow(
    "mutable ref",
  );
  expect(get).not.toHaveBeenCalled();
});

test("reports a missing file separately from a denied request", async () => {
  vi.stubGlobal(
    "fetch",
    vi
      .fn()
      .mockResolvedValueOnce(new Response(json))
      .mockResolvedValueOnce(new Response(null, { status: 404 })),
  );
  await expect(openPackage(url, options)).rejects.toMatchObject({ key: resource.path });
});

test.each(["%72efs/heads/main", "%2548EAD", "v1%2fHEAD", "v1%5crefs"])(
  "refuses ambiguous descriptor directory %s before fetching",
  async (directory) => {
    const get = remote();
    await expect(
      openPackage(url.replace("/1/", "/" + directory + "/"), options),
    ).rejects.toBeInstanceOf(PackageError);
    expect(get).not.toHaveBeenCalled();
  },
);

test("rejects conflicting trust choices from JavaScript callers", async () => {
  const get = remote();
  // @ts-expect-error The two trust options are mutually exclusive.
  await expect(openPackage(url, { ...options, descriptorHash: hash(json) })).rejects.toMatchObject({
    code: "invalid",
  });
  expect(get).not.toHaveBeenCalled();
});

test.each(["header", "footer"])(
  "rejects a malformed Parquet %s even with matching digest",
  async (part) => {
    const bytes = new Uint8Array(data);
    bytes[part === "header" ? 0 : bytes.length - 1] = 0;
    remote(
      JSON.stringify({ ...descriptor, resources: [{ ...resource, hash: hash(bytes) }] }),
      bytes,
    );
    await expect(openPackage(url, options)).rejects.toMatchObject({ code: "invalid" });
  },
);

const fields = [
  { name: "lg_code", type: "string" },
  { name: "n", type: "integer" },
  { name: "name", type: "string" },
];
function withFields(columns: unknown[]) {
  remote(
    JSON.stringify({ ...descriptor, resources: [{ ...resource, schema: { fields: columns } }] }),
  );
}
test("checks an embedded schema without converting string codes or integers", async () => {
  withFields(fields);
  const { parquet } = await openPackage(url, options);
  expect(await readRows(parquet, { rowEnd: 1 })).toEqual([
    { lg_code: "000000", n: 0n, name: "town 0" },
  ]);
});
test.each([
  [fields.slice(1)],
  [[...fields].reverse()],
  [[fields[0], { name: "n", type: "boolean" }, fields[2]]],
  [[{ ...fields[0], name: "other" }, ...fields.slice(1)]],
])("refuses contradictory schema %#", async (columns) => {
  withFields(columns);
  await expect(openPackage(url, options)).rejects.toMatchObject({ code: "invalid" });
});

test("validates flat types and leaves metadata and values intact", async () => {
  const bytes = new Uint8Array(await readFile("test/fixture/package.parquet"));
  const schema = {
    fieldsMatch: "exact",
    missingValues: [""],
    fields: [
      {
        name: "code",
        type: "string",
        title: "Code",
        description: "May be empty",
        constraints: { required: true, minLength: 1 },
      },
      { name: "id", type: "integer" },
      { name: "flag", type: "boolean" },
      { name: "f", type: "number" },
      { name: "d", type: "number" },
      { name: "amount", type: "number" },
      { name: "day", type: "date" },
      { name: "ts", type: "datetime" },
    ],
  };
  const value = {
    ...descriptor,
    resources: [{ ...resource, bytes: bytes.length, hash: hash(bytes), schema }],
  };
  remote(JSON.stringify(value), bytes);
  const result = await openPackage(url, options);
  expect(result.descriptor).toEqual(value);
  expect(await readRows(result.parquet)).toMatchObject([
    { code: "", id: 9007199254740993n, flag: true },
  ]);
});

test("rejects nested columns even for any", async () => {
  const nested = "test/fixture/repo/tables/main/nested";
  const bytes = new Uint8Array(await readFile(join(nested, (await readdir(nested)).sort()[0])));
  const schema = { fields: ["id", "s", "l", "m"].map((name) => ({ name, type: "any" })) };
  remote(
    JSON.stringify({
      ...descriptor,
      resources: [{ ...resource, bytes: bytes.length, hash: hash(bytes), schema }],
    }),
    bytes,
  );
  await expect(openPackage(url, options)).rejects.toMatchObject({ code: "unsupported" });
});

test("defaults omitted field types to any", async () => {
  withFields(fields.map(({ name }) => ({ name })));
  await expect(openPackage(url, options)).resolves.toHaveProperty("parquet");
});

test("allows any on flat fields", async () => {
  withFields(fields.map(({ name }) => ({ name, type: "any" })));
  await expect(openPackage(url, options)).resolves.toHaveProperty("parquet");
});

test.each([
  { fields, fieldsMatch: "subset" },
  { fields: [{ ...fields[0], type: "object" }, ...fields.slice(1)] },
])("rejects unsupported schema %#", async (schema) => {
  remote(JSON.stringify({ ...descriptor, resources: [{ ...resource, schema }] }));
  await expect(openPackage(url, options)).rejects.toMatchObject({ code: "unsupported" });
});

test.each(["opaqueredirect", "opaque"])("explains browser redirects (%s)", async (type) => {
  vi.stubGlobal("fetch", vi.fn().mockResolvedValue({ type, status: 0 }));
  await expect(openPackage(url, options)).rejects.toMatchObject({
    code: "access",
    message: expect.stringMatching(/redirect/i),
  });
});

test.each([
  [403, "access"],
  [503, "http"],
])("classifies HTTP %i", async (status, code) => {
  vi.stubGlobal("fetch", vi.fn().mockResolvedValue(new Response(null, { status })));
  await expect(openPackage(url, options)).rejects.toMatchObject({ code });
});

test("moves a release and reopens it with another alias and the same descriptor digest", async () => {
  const root = await mkdtemp(join(tmpdir(), "fdl-move-"));
  try {
    const from = join(root, "from");
    const to = join(root, "to");
    await mkdir(join(from, "data"), { recursive: true });
    const path = "data/town.parquet";
    await writeFile(join(from, path), data);
    await writeFile(
      join(from, "datapackage.json"),
      JSON.stringify({ ...descriptor, resources: [{ ...resource, path }] }),
    );
    const first = await openLocalPackage(join(from, "datapackage.json"), options);
    await rename(from, to);
    await expect(openLocalPackage(join(from, "datapackage.json"), options)).rejects.toMatchObject({
      key: "datapackage.json",
    });
    const second = await openLocalPackage(join(to, "datapackage.json"), {
      alias: "moved",
      publisher: options.publisher,
      descriptorHash: first.descriptorHash,
    });
    expect(second.relation).toBe("moved.geo.town");
    const rows = await readWhere(first.parquet, "lg_code", "000000");
    expect(rows).toHaveLength(1000);
    expect(await readWhere(second.parquet, "lg_code", "000000")).toEqual(rows);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
