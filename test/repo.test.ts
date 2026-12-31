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

it("uses injected fetch and the listed commits path by version or ID", async () => {
  const path = "commits/" + commit + ".json";
  const legacy = { ...manifest, $schema: "https://fdl.queria.io/profiles/2/datapackage.json" };
  const external = vi.fn(async () => {
    throw new Error("global fetch must not be used");
  });
  vi.stubGlobal("fetch", external);
  for (const version of ["2.0.1", commit]) {
    const injected = vi.fn(async (url: string, init?: RequestInit) => {
      expect(init?.redirect).toBe("error");
      expect(new Headers(init?.headers).get("Authorization")).toBe("Bearer example");
      if (url === root + "datapackage.json")
        return Response.json({ resources: [{ ...last, path }] });
      if (url === root + path) return Response.json(legacy);
      throw new Error("unexpected URL");
    });
    const dataset = await resolve(root, { version, fetch: injected, token: "example" });
    expect(injected).toHaveBeenCalledTimes(1);
    expect(await dataset.describe()).toEqual(legacy);
    expect(injected).toHaveBeenCalledTimes(2);
  }
  expect(external).not.toHaveBeenCalled();
});

it("finds unpublished legacy commits only after 404s", async () => {
  const calls: string[] = [];
  const dataset = await resolve(root, {
    version: commit,
    fetch: async (url) => {
      calls.push(url.slice(root.length));
      if (url === root + "commits/" + commit + ".json")
        return Response.json({
          ...manifest,
          $schema: "https://fdl.queria.io/profiles/2/datapackage.json",
        });
      return new Response(null, { status: 404 });
    },
  });
  expect((await dataset.describe())["fdl:commit"]).toBe(commit);
  expect(calls).toEqual(["datapackage.json", last.path, "commits/" + commit + ".json"]);
});

it("does not retry an unauthorized, withdrawn or expired description at an alternate URL", async () => {
  for (const status of [401, 403, 500, "fdl:withdrawn", "fdl:expired"]) {
    const fetch = vi.fn(async (url: string) => {
      if (url === root + "datapackage.json") return Response.json(list);
      return typeof status === "number"
        ? new Response(null, { status })
        : Response.json({ [status]: "removed" });
    });
    const dataset = await resolve(root, { fetch });
    await expect(dataset.describe()).rejects.toThrow(
      typeof status === "number" ? FdlError : ExpiredError,
    );
    expect(fetch).toHaveBeenCalledTimes(2);
  }
});

it("keeps a description without table paths pinned when a new release appears", async () => {
  const releases = { resources: [...list.resources] };
  const description = {
    ...manifest,
    resources: [
      { name: "main.ordinary", type: "table", description: "An integer" },
      { name: "main.blank", type: "table" },
      { name: "main.filtered", type: "table" },
      { name: "guide", path: "assets/guide.md" },
    ],
  };
  const fetch = serve(releases, description);
  const pinned = await resolve(root);
  const next = "018e0000-1234-7000-a000-000000000099";
  releases.resources.push({
    ...last,
    name: "2.0.2",
    path: `datapackage-${next}.json`,
    "fdl:commit": next,
    "fdl:version": "2.0.2",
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
