import { createHash } from "node:crypto";
import { mkdtemp, readFile, readdir, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, expect, test, vi } from "vitest";
import { open, openPackage, readRows, readWhere } from "../src/index.js";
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

test("local authoring, explicit selection, relocation and symlink containment", async () => {
  const root = await mkdtemp(join(tmpdir(), "fdl-package-"));
  try {
    const path = join(root, "datapackage.json");
    await writeFile(path, JSON.stringify({ ...descriptor, version: undefined }));
    await writeFile(join(root, resource.path), data);
    await expect(open(fileStore(root))).rejects.toThrow();
    const result = await openLocalPackage(path, { ...options, alias: "other" });
    expect(result.version).toBeUndefined();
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
  { fdlPackage: { profile: "0.1", indexes: {} } },
  { fdlPackage: { profile: "0.2" } },
  { resources: [resource, { name: "index" }] },
  { resources: [{ ...resource, type: undefined }] },
  { resources: [{ ...resource, schema: {} }] },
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
  json.replace(resource.hash, "bad"),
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
