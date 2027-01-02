import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { afterEach, expect, it, vi } from "vitest";
import { connectCatalog, versions, resolve, ExpiredError, FdlError } from "../src/index.js";

const hash = (body: unknown) =>
  "sha256:" + createHash("sha256").update(JSON.stringify(body)).digest("hex");
const root = "https://data.example.org/lake/";
const read = (name: string) =>
  JSON.parse(readFileSync(new URL("./fixture/rest-repo/" + name, import.meta.url), "utf8"));
const list = read("datapackage.json");
const last = list.resources[2];
const commit = last["fdl:commit"];
const manifest = read(last.path);
const expired = "2027-01-02T00:00:00Z";
function release(name: string, i: number) {
  const id = commit.slice(0, -6) + String(i).padStart(6, "0");
  return { ...last, name, path: "datapackage-" + id + ".json", "fdl:commit": id };
}

function serve(catalog: unknown = list, description: unknown = manifest) {
  const fetch = vi.fn(async (url: string, _init?: RequestInit) => {
    const body =
      url === root + "datapackage.json" ? catalog : url === root + last.path ? description : null;
    if (body === manifest)
      return new Response(
        readFileSync(new URL("./fixture/rest-repo/" + last.path, import.meta.url), "utf8"),
      );
    return body ? Response.json(body) : new Response(null, { status: 404 });
  });
  vi.stubGlobal("fetch", fetch);
  return fetch;
}
afterEach(() => vi.unstubAllGlobals());

it("pins the catalog with one request and fetches the description only on demand", async () => {
  const fetch = serve();
  const data = await resolve(root.slice(0, -1), { token: "test-token" });
  expect(data).toMatchObject({ version: "2.0.1", commit, catalogUrl: root + "rest/" + commit });
  expect(fetch).toHaveBeenCalledTimes(1);
  expect(JSON.stringify(data)).not.toContain("test-token");
  expect(await data.describe()).toEqual(manifest);
  expect(fetch.mock.calls.map(([url]) => url)).toEqual([
    root + "datapackage.json",
    root + last.path,
  ]);
  for (const [, init] of fetch.mock.calls)
    expect(init).toMatchObject({
      redirect: "manual",
      headers: { Authorization: "Bearer test-token" },
    });
});

it("resolves exact versions, caret ranges, numeric ordering and published IDs", async () => {
  serve({ ...list, resources: [...list.resources, release("2.10.0", 0)] });
  for (const [version, expected] of [
    ["latest", "2.10.0"],
    ["^1", "1.0.0"],
    ["^2.9", "2.10.0"],
    ["^2.0.1", "2.10.0"],
    ["2.0.0", "2.0.0"],
    [list.resources[0]["fdl:commit"], "1.0.0"],
  ]) {
    expect((await resolve(root, { version })).version).toBe(expected);
  }
  for (const version of ["^3", "2", "bad", "9.0.0"])
    await expect(resolve(root, { version })).rejects.toThrow(FdlError);
});

it("skips expired versions and rejects direct requests", async () => {
  serve({
    ...list,
    resources: [
      ...list.resources.slice(0, 2),
      { ...last, hash: undefined, "fdl:expired": expired },
    ],
  });
  expect((await resolve(root, { version: "^2" })).version).toBe("2.0.0");
  for (const version of [commit, "2.0.1"])
    await expect(resolve(root, { version })).rejects.toThrow(ExpiredError);
});

it("does not probe an unlisted commit or fall back on a missing release index", async () => {
  for (const index of [null, { ...list, resources: list.resources.slice(0, 2) }]) {
    const fetch = serve(index);
    await expect(resolve(root, { version: commit })).rejects.toThrow(FdlError);
    expect(fetch).toHaveBeenCalledTimes(1);
  }
});
it("fails closed on invalid root identity, duplicate assignments and ambiguous states", async () => {
  for (const patch of [
    { id: undefined },
    { id: "invalid" },
    { name: undefined },
    { name: "  " },
    { resources: [...list.resources, release(last.name, 0)] },
    { resources: [...list.resources, { ...last, name: "4.0.0" }] },
    ...[
      { "fdl:version": "4.0.0" },
      { "fdl:withdrawn": "gone" },
      { "fdl:expiring": true },
      { "fdl:expired": null },
      { "fdl:expired": "2027-02-31T00:00:00Z" },
      { path: undefined },
      { path: list.resources[0].path },
      { name: "bad" },
    ].map((data) => ({ resources: [{ ...last, ...data }] })),
  ]) {
    const fetch = serve({ ...list, ...patch });
    await expect(resolve(root)).rejects.toThrow(FdlError);
    expect(fetch).toHaveBeenCalledTimes(1);
  }
});
it("checks the version and schema when describing a package", async () => {
  for (const patch of [
    { "fdl:commit": "wrong" },
    { $schema: "unknown" },
    { name: "wrong" },
    { id: undefined },
    { "fdl:withdrawn": "gone" },
  ]) {
    const body = { ...manifest, ...patch };
    serve({ ...list, resources: [{ ...last, hash: hash(body) }] }, body);
    await expect((await resolve(root)).describe()).rejects.toThrow(FdlError);
  }
});

it("does not send credentials to URLs from version data", async () => {
  const fetch = serve({ ...list, resources: [{ ...last, path: "https://elsewhere.example.org" }] });
  await expect(resolve(root, { token: "test" })).rejects.toThrow(FdlError);
  expect(fetch).toHaveBeenCalledTimes(1);
  serve({ ...list, resources: [{ ...last, "fdl:commit": "../bad" }] });
  await expect(resolve(root)).rejects.toThrow(FdlError);
});

it("rejects invalid roots before fetch", async () => {
  const fetch = serve();
  for (const url of [
    "not a URL",
    "ftp://example.org",
    "https://user:pass@example.org",
    root + "?",
    root + "#fragment",
  ])
    await expect(resolve(url)).rejects.toThrow(FdlError);
  expect(fetch).not.toHaveBeenCalled();
});

it("fails closed on denied access", async () => {
  vi.stubGlobal("fetch", async () => new Response(null, { status: 403 }));
  await expect(resolve(root, { version: commit })).rejects.toThrow("403");
});

it("rejects legacy paths without fetching them", async () => {
  const fetch = serve({ resources: [{ ...last, path: "commits/" + commit + ".json" }] });
  await expect(resolve(root)).rejects.toThrow(FdlError);
  expect(fetch).toHaveBeenCalledTimes(1);
});
it("does not retry an unauthorized, withdrawn or expired description at an alternate URL", async () => {
  for (const status of [302, 401, 403, 500, "fdl:withdrawn", "fdl:expired"]) {
    const fetch = vi.fn(async (url: string) => {
      if (url === root + "datapackage.json")
        return Response.json({
          ...list,
          resources: [{ ...last, hash: hash({ [status]: "removed" }) }],
        });
      return typeof status === "number"
        ? new Response(null, { status })
        : Response.json({ [status]: "removed" });
    });
    const dataset = await resolve(root, { fetch });
    await expect(dataset.describe()).rejects.toThrow(FdlError);
    expect(fetch).toHaveBeenCalledTimes(2);
  }
});

it("lists releases in catalog order with status and a single authenticated request", async () => {
  const fetch = serve({
    ...list,
    resources: [
      { ...last, "fdl:version": last.name },
      { ...list.resources[0], "fdl:version": "1.0.0", "fdl:expired": expired },
    ],
  });
  expect(await versions(root, { token: "test" })).toMatchObject([
    {
      version: "2.0.1",
      commit,
      expired: false,
      published: last["fdl:published"],
      hash: last.hash,
      manifestUrl: root + last.path,
    },
    { version: "1.0.0", expired: true },
  ]);
  expect(fetch).toHaveBeenCalledExactlyOnceWith(
    root + "datapackage.json",
    expect.objectContaining({ headers: { Authorization: "Bearer test" } }),
  );
});

it("selects the highest numeric release within FDL ranges", async () => {
  serve({
    ...list,
    resources: ["0.0.3", "0.0.4", "0.3.1", "0.4.0", "1.0.0", "1.0.9", "1.1.0", "2.0.0"].map(
      release,
    ),
  });
  for (const [version, expected] of Object.entries({
    "^0.0.3": "0.0.3",
    "^0.0": "0.0.4",
    "^0.3.0": "0.3.1",
    "^0": "0.4.0",
    "~1.0": "1.0.9",
    "=1.0.0": "1.0.0",
    "*": "2.0.0",
    ">=1.0.0, <2": "1.1.0",
    ">0.3 <=1.0.0": "1.0.0",
  }))
    expect((await resolve(root, { version })).version).toBe(expected);
  for (const version of ["01.0.0", ">=1,", "~", "^0.0.2", "^1.0.0.1"])
    await expect(resolve(root, { version })).rejects.toThrow(FdlError);
});

it("verifies exact bytes before parsing and retries only on explicit demand", async () => {
  const fetch = serve();
  const data = await resolve(root);
  expect(data).toMatchObject({ id: list.id, hash: last.hash, manifestUrl: root + last.path });
  const raw = readFileSync(new URL("./fixture/rest-repo/" + last.path, import.meta.url), "utf8");
  for (const text of [raw + " ", "{"]) {
    fetch.mockResolvedValueOnce(new Response(text));
    await expect(data.dependencies()).rejects.toThrow("SHA-256 mismatch");
  }
  expect(await data.describe()).toEqual(manifest);
  expect(fetch).toHaveBeenCalledTimes(4);
});

it("requires a valid digest for published descriptions and checks dataset identity", async () => {
  serve({ ...list, resources: [{ ...last, hash: "sha256:bad" }] });
  await expect(resolve(root)).rejects.toThrow(FdlError);
  const fetch = serve({ ...list, resources: [{ ...last, hash: undefined }] });
  await expect(resolve(root)).rejects.toThrow(FdlError);
  expect(fetch).toHaveBeenCalledTimes(1);
  serve({ ...list, id: commit });
  await expect((await resolve(root)).describe()).rejects.toThrow("dataset ID mismatch");
});

it("keeps a description without table paths pinned when a new release appears", async () => {
  const description = {
    ...manifest,
    resources: [
      { name: "main.ordinary", type: "table", description: "An integer" },
      { name: "main.blank", type: "table" },
      { name: "main.filtered", type: "table" },
      { name: "guide", path: "assets/guide.md" },
    ],
  };
  const releases = {
    ...list,
    resources: [...list.resources.slice(0, 2), { ...last, hash: hash(description) }],
  };
  const fetch = serve(releases, description);
  const pinned = await resolve(root);
  const next = "018e0000-1234-7000-a000-000000000099";
  releases.resources.push({
    ...last,
    name: "2.0.2",
    path: `datapackage-${next}.json`,
    "fdl:commit": next,
  });
  expect((await resolve(root)).catalogUrl).toBe(root + "rest/" + next);
  expect(pinned.catalogUrl).toBe(root + "rest/" + commit);
  expect(await pinned.describe()).toEqual(description);
  expect(fetch.mock.calls.map(([url]) => url)).toEqual([
    root + "datapackage.json",
    root + "datapackage.json",
    root + last.path,
  ]);
});

it("resolves package names at Queria or an explicit registry and preserves direct URLs", async () => {
  const fetch = vi.fn(async (_url: string) => Response.json(list));
  const fixed = await resolve("owner/some.data@1.0.0", { fetch });
  expect(fixed.version).toBe("1.0.0");
  expect(fixed.catalogUrl).toBe(
    "https://data.queria.io/datasets/owner/some.data/rest/" + fixed.commit,
  );
  await versions("owner/data", { fetch });
  await resolve("owner/data@^2", { fetch, registry: root.slice(0, -1) });
  await resolve(root, { fetch, registry: "invalid" });
  expect(fetch.mock.calls.map(([url]) => url)).toEqual([
    "https://data.queria.io/datasets/owner/some.data/datapackage.json",
    "https://data.queria.io/datasets/owner/data/datapackage.json",
    root + "owner/data/datapackage.json",
    root + "datapackage.json",
  ]);
});

it("rejects malformed names before sending tokens and never retries another registry", async () => {
  const fetch = serve();
  for (const ref of [
    "a/..",
    "../data",
    "a/%2e",
    "a/b?",
    "a/b#",
    "a/b/c",
    "a/b@",
    "a/b@x",
    "a/b@1.2.1@1.2.1",
  ])
    await expect(resolve(ref, { token: "test" })).rejects.toThrow(FdlError);
  await expect(resolve("a/b@1.0.0", { version: "latest" })).rejects.toThrow(FdlError);
  await expect(versions("a/b@1.0.0")).rejects.toThrow(FdlError);
  await expect(resolve("a/b", { registry: "" })).rejects.toThrow(FdlError);
  expect(fetch).not.toHaveBeenCalled();
  await expect(resolve("a/b", { registry: root })).rejects.toThrow("404");
  expect(fetch.mock.calls.map(([url]) => url)).toEqual([root + "a/b/datapackage.json"]);
});

it("rejects ambiguous URL roots before sending any request", async () => {
  const fetch = vi.fn();
  for (const invalid of [
    "https://a:b@host/",
    "https://@host/",
    "https://host:0/",
    "https://host/a b",
    "https://host/a\\b",
    "https://host/a/../b",
    "https://host/./b",
    "https://host/a/%2e./b",
    "https://host/a%2Fb",
    "https://host/a%5cb",
    "https://host/?x",
    "https://host/#x",
  ]) {
    await expect(resolve(invalid, { fetch })).rejects.toThrow(FdlError);
    await expect(resolve("demo/pkg", { registry: invalid, fetch })).rejects.toThrow(FdlError);
  }
  expect(fetch).not.toHaveBeenCalled();
});

it("blocks bearer tokens on insecure remote hosts and allows loopback", async () => {
  const fetch = vi.fn(async () => Response.json(list));
  const options = { token: "test", fetch };
  await expect(
    resolve("demo/pkg", { ...options, registry: "http://host.example/" }),
  ).rejects.toThrow(/HTTPS/);
  await expect(versions("http://localhost.example/", options)).rejects.toThrow(/HTTPS/);
  await expect(connectCatalog("http://host.example/rest/" + commit, options)).rejects.toThrow(
    /HTTPS/,
  );
  expect(fetch).not.toHaveBeenCalled();
  for (const host of ["localhost", "127.0.0.1", "[::1]"]) {
    await resolve("http://" + host + ":3000/demo/pkg/", options);
  }
  expect(fetch).toHaveBeenCalledTimes(3);
});
