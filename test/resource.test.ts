import { createHash } from "node:crypto";
import { expect, expectTypeOf, it, vi } from "vitest";
import { FdlError, resolve, connect } from "../src/index.js";

const root = "https://data.example.org/models/";
const commit = "01a2c94b-1549-7234-8594-079f990ffcd5";
const key = "datapackage-" + commit + ".json";
const digest = (data: string | Uint8Array) => createHash("sha256").update(data).digest("hex");
const model = { title: "人口" };
const text = JSON.stringify(model);
const content = new TextEncoder().encode(text);
function file(data: Uint8Array) {
  const sha = digest(data);
  return { name: "model", bytes: data.byteLength, path: "assets/" + sha, hash: "sha256:" + sha };
}
const entry = file(content);

async function open(
  resources: unknown[] = [entry],
  asset: () => Response = () => new Response(content),
  corruptManifest = false,
) {
  const manifest = JSON.stringify({
    $schema: "https://fdl.queria.io/schemas/v2/manifest.json",
    id: commit,
    name: "models",
    created: "2026-12-31T00:00:00Z",
    "fdl:commit": commit,
    resources,
  });
  const release = {
    path: key,
    name: "1.0.0",
    "fdl:commit": commit,
    hash: "sha256:" + digest(manifest),
  };
  const fetch = vi.fn(async (url: string, _init?: RequestInit) => {
    if (url === root + "datapackage.json")
      return Response.json({ id: commit, name: "models", resources: [release] });
    if (url === root + key) return new Response(corruptManifest ? manifest + " " : manifest);
    return asset();
  });
  const dataset = await resolve(root, { fetch, token: "test-token" });
  return { fetch, dataset };
}

it("reads a logical name on demand from the pinned package, without opening a table", async () => {
  const { dataset, fetch } = await open();
  const resource = dataset.resource("model");
  expectTypeOf(resource.bytes).returns.toEqualTypeOf<Promise<Uint8Array>>();
  expectTypeOf(resource.text).returns.toEqualTypeOf<Promise<string>>();
  expectTypeOf(resource.json).returns.toEqualTypeOf<Promise<unknown>>();
  expect(fetch).toHaveBeenCalledTimes(1);
  expect(JSON.stringify(resource)).not.toContain("test-token");
  const signal = new AbortController().signal;
  expect(await resource.json({ signal })).toEqual(model);
  expect(fetch.mock.calls.map(([url]) => url)).toEqual([
    root + "datapackage.json",
    root + key,
    root + entry.path,
  ]);
  for (const [, init] of fetch.mock.calls.slice(1))
    expect(init).toMatchObject({
      signal,
      redirect: "manual",
      headers: { Authorization: "Bearer test-token" },
    });
  expect(await resource.text()).toBe(text);
  expect(await resource.bytes()).toEqual(content);
});

it.each([new Uint8Array(), Uint8Array.of(0, 255, 128)])(
  "preserves arbitrary bytes %j",
  async (data) => {
    const { dataset } = await open([file(data)], () => new Response(data));
    expect(await dataset.resource("model").bytes()).toEqual(data);
  },
);

it.each([
  ["unknown name", [{ ...entry, name: "another" }]],
  ["duplicate name", [entry, entry]],
  ["table", [{ ...entry, type: "table" }]],
  ["multiple files", [{ ...entry, path: [entry.path] }]],
  ["source only", [{ ...entry, path: undefined, "fdl:sourcePath": entry.path }]],
  ["external URL", [{ ...entry, path: "https://other.example/" + entry.path }]],
  ["traversal", [{ ...entry, path: "../" + entry.path }]],
  ["query", [{ ...entry, path: entry.path + "?redirect" }]],
  ["mismatched path", [{ ...entry, path: "assets/" + "0".repeat(64) }]],
  [
    "uppercase hex",
    [
      {
        ...entry,
        path: "assets/" + digest(content).toUpperCase(),
        hash: "sha256:" + digest(content).toUpperCase(),
      },
    ],
  ],
  ["missing hash", [{ ...entry, hash: undefined }]],
  ["missing length", [{ ...entry, bytes: undefined }]],
  ["invalid length", [{ ...entry, bytes: -1 }]],
  ["string length", [{ ...entry, bytes: String(entry.bytes) }]],
] as const)("rejects %s before requesting file bytes", async (_, resources) => {
  const { dataset, fetch } = await open([...resources]);
  await expect(dataset.resource("model").bytes()).rejects.toThrow(FdlError);
  expect(fetch).toHaveBeenCalledTimes(2);
});

it("checks the manifest hash before following a resource reference", async () => {
  const { dataset, fetch } = await open([entry], undefined, true);
  await expect(dataset.resource("model").text()).rejects.toThrow(FdlError);
  expect(fetch).toHaveBeenCalledTimes(2);
});

it("checks length and SHA-256 before decoding or parsing JSON", async () => {
  const wrongLength = await open([{ ...entry, bytes: text.length }]);
  await expect(wrongLength.dataset.resource("model").text()).rejects.toThrow(FdlError);
  const changed = await open([entry], () => new Response(new Uint8Array(content.byteLength)));
  await expect(changed.dataset.resource("model").json()).rejects.toThrow(FdlError);
});

it("rejects verified content that is not JSON", async () => {
  const { dataset } = await open([file(new Uint8Array())], () => new Response(""));
  await expect(dataset.resource("model").json()).rejects.toThrow(SyntaxError);
});

it.each([302, 404, 503])("rejects HTTP %i even with a valid body", async (status) => {
  const { dataset } = await open([entry], () => new Response(content, { status }));
  await expect(dataset.resource("model").bytes()).rejects.toThrow(FdlError);
});

it("honors cancellation before and during a read without poisoning the handle", async () => {
  const controller = new AbortController();
  const { dataset, fetch } = await open([entry], () => {
    controller.abort();
    return new Response(content);
  });
  const resource = dataset.resource("model");
  const signal = AbortSignal.abort();
  await expect(resource.text({ signal })).rejects.toBe(signal.reason);
  expect(fetch).toHaveBeenCalledTimes(1);
  await expect(resource.bytes({ signal: controller.signal })).rejects.toMatchObject({
    name: "AbortError",
  });
  expect(await resource.text()).toBe(text);
});

it("opens file packages without REST, even for invalid table queries", async () => {
  const { dataset, fetch } = await open();
  expect(dataset.catalogUrl).toBe(root + "rest/" + commit);
  fetch.mockClear();
  const db = await connect(root, { fetch });
  expect(db).not.toHaveProperty("catalogUrl");
  expect(await db.resource("model").json()).toEqual(model);
  await expect(db.query('SELECT * FROM "main.missing"')).rejects.toThrow(/no tables/);
  expect(fetch.mock.calls.map(([url]) => url)).toEqual([
    root + "datapackage.json",
    root + key,
    root + entry.path,
  ]);
});
