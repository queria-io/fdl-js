import { readFileSync } from "node:fs";
import { afterEach, expect, it, vi } from "vitest";
import { resolve, ExpiredError, FdlError } from "../src/index.js";

const root = "https://data.example.org/lake/";
const read = (name: string) =>
  JSON.parse(readFileSync(new URL("./fixture/rest-repo/" + name, import.meta.url), "utf8"));
const list = read("datapackage.json");
const last = list.resources[2];
const commit = last["fdl:commit"];
const manifest = read(last.path);

function serve(catalog: unknown = list, description: unknown = manifest) {
  const fetch = vi.fn(async (url: string, _init?: RequestInit) => {
    const body =
      url === root + "datapackage.json" ? catalog : url === root + last.path ? description : null;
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
      redirect: "error",
      headers: { Authorization: "Bearer test-token" },
    });
});

it("resolves exact versions, caret ranges, numeric ordering and published IDs", async () => {
  serve({ resources: [{ ...last, "fdl:version": "2.10.0" }, ...list.resources] });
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

it.each(["fdl:expired", "fdl:withdrawn"])("skips %s and rejects a direct request", async (key) => {
  serve({ resources: [...list.resources.slice(0, 2), { ...last, [key]: "reason" }] });
  expect((await resolve(root, { version: "^2" })).version).toBe("2.0.0");
  for (const version of [commit, "2.0.1"])
    await expect(resolve(root, { version })).rejects.toThrow(ExpiredError);
});

it("verifies an unpublished ID through its description", async () => {
  const fetch = serve(null);
  const data = await resolve(root, { version: commit });
  expect(data.version).toBeUndefined();
  expect(await data.describe()).toEqual(manifest);
  expect(fetch).toHaveBeenCalledTimes(2);
  serve(null, { "fdl:withdrawn": "gone" });
  await expect(resolve(root, { version: commit })).rejects.toThrow(ExpiredError);
});

it("checks the version and schema when describing a package", async () => {
  for (const patch of [
    { "fdl:commit": "wrong" },
    { $schema: "unknown" },
    { "fdl:withdrawn": "gone" },
  ]) {
    serve(list, { ...manifest, ...patch });
    await expect((await resolve(root)).describe()).rejects.toThrow(FdlError);
  }
});

it("does not send credentials to URLs from version data", async () => {
  const fetch = serve({ resources: [{ ...last, path: "https://elsewhere.example.org" }] });
  await (await resolve(root, { token: "test" })).describe();
  expect(fetch.mock.calls[1]?.[0]).toBe(root + last.path);
  serve({ resources: [{ ...last, "fdl:commit": "../bad" }] });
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
