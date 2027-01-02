import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { afterEach, expect, it, vi } from "vitest";
import { connect, FdlError } from "../src/index.js";

const url = "https://example.org/lake/";
const data = (key: string) => readFileSync(new URL("./fixture/rest-repo/" + key, import.meta.url));
const list = JSON.parse(data("datapackage.json").toString());
const pin = (index: number) => {
  const row = list.resources[index];
  const version = row.name;
  return {
    id: list.id,
    version,
    commit: row["fdl:commit"],
    hash: row.hash,
    requested: { url, version },
    url,
  };
};
const history = pin(0);
const current = pin(2);
const lock = { lockfileVersion: 2, dependencies: { history, current } };
const pkg = { dependencies: { history: history.requested, current: current.requested } };

function serve(custom: Record<string, Buffer> = {}) {
  const fetch = vi.fn(async (path: string, init?: RequestInit) => {
    expect(new Headers(init?.headers).has("Authorization")).toBe(false);
    expect(path.startsWith(url)).toBe(true);
    const key = path.slice(url.length);
    const contents = custom[key] ?? data(key);
    const range = /bytes=(\d+)-(\d+)/.exec(new Headers(init?.headers).get("range") ?? "");
    return new Response(
      init?.method === "HEAD"
        ? null
        : Uint8Array.from(range ? contents.subarray(+range[1], +range[2] + 1) : contents),
      { status: range ? 206 : 200, headers: { "Content-Length": String(contents.length) } },
    );
  });
  vi.stubGlobal("fetch", fetch);
  return fetch;
}
afterEach(() => vi.unstubAllGlobals());

it.each([{ package: pkg }, { lock }, { package: pkg, lock }])(
  "joins the releases in the imported project files",
  async (input) => {
    serve();
    const db = await connect(input, { registry: "https://unexpected.invalid/" });
    expect(db.datasets.history.version).toBe("1.0.0");
    expect(db.datasets.current.version).toBe("2.0.1");
    const result = await db.query(
      'SELECT a.i FROM "history.main.gone" a JOIN "current.main.gone" b ON a.i=b.i ORDER BY a.i',
    );
    expect((await result.toArray()).map((r) => Number(r.i))).toEqual([5, 6, 7, 8, 9]);
  },
);

it("pins a URL even when a newer release meets the same condition", async () => {
  serve();
  const requested = { url, version: "*" };
  const pkg = { dependencies: { demo: requested } };
  const lock = { lockfileVersion: 2, dependencies: { demo: { ...history, requested } } };
  expect(
    (await connect({ package: pkg }, { registry: "https://other.invalid/" })).datasets.demo.version,
  ).toBe("2.0.1");
  expect((await connect({ package: pkg, lock })).datasets.demo.version).toBe("1.0.0");
});

it("rejects stored names in every source and lock before contacting any registry", async () => {
  const fetch = serve();
  const requested = "demo/lake@*";
  const packageDoc = { dependencies: { current: current.requested, demo: requested } };
  const demo = { ...history, url: "https://data.queria.io/datasets/demo/lake/", requested };
  const lockDoc = { lockfileVersion: 2, dependencies: { current, demo } };
  for (const input of [
    { package: packageDoc },
    { lock: lockDoc },
    { package: packageDoc, lock: lockDoc },
  ]) {
    await expect(connect(input, { registry: "https://private.invalid/" })).rejects.toThrow(
      /dependency declaration/,
    );
    await expect(connect({ ...input, only: ["current"] })).rejects.toThrow(
      /dependency declaration/,
    );
  }
  expect(fetch).not.toHaveBeenCalled();
});

it("rejects an upstream reassigning a locked version without fetching its new manifest", async () => {
  const row = list.resources[0];
  const one = { lockfileVersion: 2, dependencies: { history } };
  for (const patch of [
    { "fdl:commit": current.commit, path: list.resources[2].path },
    { hash: current.hash },
  ]) {
    const fetch = serve({
      "datapackage.json": Buffer.from(
        JSON.stringify({ ...list, resources: [{ ...row, ...patch }] }),
      ),
    });
    await expect(connect({ lock: one })).rejects.toThrow(/pin mismatch/);
    expect(fetch.mock.calls.map(([path]) => path)).toEqual([url + "datapackage.json"]);
  }
});

it("requires an ID in the index even when the description has one", async () => {
  const fetch = serve({
    "datapackage.json": Buffer.from(JSON.stringify({ ...list, id: undefined })),
  });
  await expect(
    connect({ lock: { lockfileVersion: 2, dependencies: { history } } }),
  ).rejects.toThrow(/dataset ID/);
  expect(fetch).toHaveBeenCalledTimes(1);
});

it("checks all inputs before requests and never treats project data as fetch options", async () => {
  const fetch = serve();
  const bad = [
    { ...history, url: "https://elsewhere.example/" },
    { ...history, path: "extra" },
    { ...history, catalog: "extra" },
    { ...history, requested: { url, version: "^2" } },
    { ...history, requested: { url, version: "1.0.0", token: "ignored" } },
  ];
  for (const item of bad)
    await expect(
      connect({ lock: { lockfileVersion: 2, dependencies: { current, bad: item } } }),
    ).rejects.toThrow(FdlError);
  await expect(connect({ lock: { ...lock, lockfileVersion: 1 } })).rejects.toThrow(FdlError);
  await expect(
    connect({ lock, package: { dependencies: { current: current.requested } } }),
  ).rejects.toThrow(/aliases/);
  await expect(
    connect({
      lock,
      package: { dependencies: { ...pkg.dependencies, history: "demo/lake@1.0.0" } },
    }),
  ).rejects.toThrow(/mismatch/);
  await expect(
    connect({
      package: { dependencies: { local: { url: "file:///tmp/", version: "1.0.0" } } },
    }),
  ).rejects.toThrow(FdlError);
  expect(fetch).not.toHaveBeenCalled();
});

it("rejects modified pins, description bytes and retired releases before any catalog request", async () => {
  const fetch = serve();
  for (const patch of [{ id: current.commit }, { commit: current.commit }, { hash: current.hash }])
    await expect(
      connect({ lock: { lockfileVersion: 2, dependencies: { x: { ...history, ...patch } } } }),
    ).rejects.toThrow(/pin mismatch/);
  expect(fetch.mock.calls.every(([path]) => path.endsWith("datapackage.json"))).toBe(true);
  const row = list.resources[0];
  const one = { lockfileVersion: 2, dependencies: { history } };
  serve({ [row.path]: Buffer.from("{}") });
  await expect(connect({ lock: one })).rejects.toThrow(/SHA-256/);
  serve({
    "datapackage.json": Buffer.from(
      JSON.stringify({ ...list, resources: [{ ...row, "fdl:expired": "2027-01-01T00:00:00Z" }] }),
    ),
  });
  await expect(connect({ lock: one })).rejects.toThrow(/expired/);
});

it("continues to accept package and lock as plain source aliases", async () => {
  serve();
  const db = await connect({ package: url, lock: { url } });
  expect(Object.keys(db.datasets).sort()).toEqual(["lock", "package"]);
});

it("checks every declaration locally but contacts only selected aliases", async () => {
  const fetch = serve();
  const requested = { url: "https://unused.example.org/", version: "2.0.1" };
  const vocabulary = { ...current, url: requested.url, requested };
  const input = {
    package: { dependencies: { ...pkg.dependencies, vocabulary: requested } },
    lock: { ...lock, dependencies: { ...lock.dependencies, vocabulary } },
    only: ["history", "current"],
  };
  const db = await connect(input);
  expect(Object.keys(db.datasets).sort()).toEqual(["current", "history"]);
  const rows = await db.query(
    'SELECT a.i FROM "history.main.gone" a JOIN "current.main.gone" b ON a.i=b.i ORDER BY a.i',
  );
  expect((await rows.toArray()).map((r) => Number(r.i))).toEqual([5, 6, 7, 8, 9]);
  await expect(db.query('SELECT * FROM "vocabulary.main.gone"')).rejects.toThrow(/Unknown dataset/);
  expect(fetch.mock.calls.every(([path]) => path.startsWith(url))).toBe(true);
  fetch.mockClear();
  input.lock.dependencies.vocabulary.hash = "invalid";
  await expect(connect(input)).rejects.toThrow(/Invalid lock entry/);
  expect(fetch).not.toHaveBeenCalled();
});

it("rejects legacy sections and invalid selections before network access", async () => {
  const fetch = serve();
  for (const key of ["fdl:dependencies", "fdl:definitions", "definitions"]) {
    await expect(connect({ package: { ...pkg, [key]: {} } })).rejects.toThrow(FdlError);
    await expect(connect({ lock: { ...lock, [key]: {} } })).rejects.toThrow(FdlError);
  }
  for (const only of [[], ["unknown"], ["history", "history"], ["toString"]])
    await expect(connect({ lock, only })).rejects.toThrow(FdlError);
  expect(fetch).not.toHaveBeenCalled();
});

it("checks conflicting pins across mirrors before applying only", async () => {
  const fetch = serve();
  const requested = { url: "https://mirror.example.org/", version: current.version };
  for (const change of [{ commit: history.commit }, { hash: history.hash }]) {
    const mirror = { ...current, ...change, requested, url: requested.url };
    await expect(
      connect({
        lock: { lockfileVersion: 2, dependencies: { current, mirror } },
        only: ["current"],
      }),
    ).rejects.toThrow(/Conflicting dependency pins/);
  }
  expect(fetch).not.toHaveBeenCalled();
});

it.each([true, false])(
  "keeps a v1 lock through a host migration (early path %s)",
  async (early) => {
    const path = early ? "commits/" + history.commit + ".json" : list.resources[0].path;
    const manifest = JSON.parse(data(list.resources[0].path).toString());
    if (early) {
      manifest["fdl:id"] = manifest.id;
      delete manifest.id;
      manifest.$schema = "https://fdl.queria.io/profiles/2/datapackage.json";
    }
    const bytes = Buffer.from(JSON.stringify(manifest));
    const hash = "sha256:" + createHash("sha256").update(bytes).digest("hex");
    const old = { ...list.resources[0], path, hash, "fdl:version": history.version };
    const pinned = {
      ...history,
      path,
      hash,
      requested: "*",
      catalog: url + "rest/" + history.commit,
    };
    const input = {
      package: { "fdl:dependencies": { demo: { url, version: "*" } } },
      lock: { lockfileVersion: 1, dependencies: { demo: pinned } },
    };
    const original = JSON.stringify(input);
    for (const count of [1, 2, 3]) {
      const fetch = serve({
        "datapackage.json": Buffer.from(
          JSON.stringify({
            ...list,
            id: count === 1 ? undefined : list.id,
            resources: [old, ...list.resources.slice(1, count)],
          }),
        ),
        [path]: bytes,
      });
      const db = await connect(input);
      expect(db.datasets.demo).toMatchObject({
        id: list.id,
        version: history.version,
        commit: history.commit,
        manifestUrl: url + path,
        hash,
      });
      expect(fetch.mock.calls.filter(([u]) => u === url + path)).toHaveLength(1);
      expect(JSON.stringify(input)).toBe(original);
    }
    const index = (item: unknown) =>
      Buffer.from(
        JSON.stringify({
          ...list,
          resources: [...(item ? [item] : []), ...list.resources.slice(1)],
        }),
      );
    for (const row of [
      null,
      { ...old, "fdl:withdrawn": "removed" },
      { ...old, "fdl:expired": "2027-01-02T00:00:00Z" },
      { ...old, hash: current.hash },
      { ...old, path: early ? list.resources[0].path : "commits/" + history.commit + ".json" },
    ]) {
      const fetch = serve({ "datapackage.json": index(row) });
      await expect(connect(input)).rejects.toThrow(FdlError);
      expect(fetch).toHaveBeenCalledTimes(1);
    }
    for (const patch of [
      { path: "../other" },
      { catalog: url + "rest/other" },
      { id: history.commit },
      { commit: current.commit },
      { version: "1.0.1" },
    ]) {
      const fetch = serve({ "datapackage.json": index(old) });
      await expect(
        connect({ lock: { lockfileVersion: 1, dependencies: { demo: { ...pinned, ...patch } } } }),
      ).rejects.toThrow(FdlError);
      expect(fetch.mock.calls.length).toBeLessThanOrEqual(1);
    }
  },
);

it("matches a normalized format 1 URL without rewriting the declaration or pin", async () => {
  const fetch = serve();
  const demo = { ...history, requested: "*", path: list.resources[0].path };
  const input = {
    package: { "fdl:dependencies": { demo: { url: url.slice(0, -1), version: "*" } } },
    lock: { lockfileVersion: 1, dependencies: { demo } },
  };
  const before = JSON.stringify(input);
  expect((await connect(input)).datasets.demo.commit).toBe(history.commit);
  expect(JSON.stringify(input)).toBe(before);
  fetch.mockClear();
  for (const other of [url + "different/", "https://other.example.org/lake/", url + "../lake/"]) {
    input.package["fdl:dependencies"].demo.url = other;
    await expect(connect(input)).rejects.toThrow(FdlError);
  }
  expect(fetch).not.toHaveBeenCalled();
});

it("requires the original URL spelling in a format 2 request", async () => {
  const fetch = serve();
  const demo = { ...history.requested, url: url.slice(0, -1) };
  await expect(
    connect({
      package: { dependencies: { demo } },
      lock: { lockfileVersion: 2, dependencies: { demo: history } },
    }),
  ).rejects.toThrow(/mismatch/);
  expect(fetch).not.toHaveBeenCalled();
});
