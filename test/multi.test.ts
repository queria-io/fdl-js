import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { expect, it, vi } from "vitest";
import { connect, resolve, type Dependency } from "../src/index.js";

const url = "https://example.org/lake/";
const bytes = (dir: string, key: string) =>
  readFileSync(new URL("./fixture/" + dir + "/" + key, import.meta.url));
const list = JSON.parse(bytes("rest-repo", "datapackage.json").toString());
const release = list.resources[0];
const pin = {
  name: "history",
  url,
  id: list.id,
  commit: release["fdl:commit"],
  version: "1.0.0",
  hash: release.hash,
};

async function parent(overrides: Partial<Dependency> = {}) {
  const manifest = {
    ...JSON.parse(bytes("rest-repo", release.path).toString()),
    dependencies: [{ ...pin, ...overrides }],
  };
  const hash = "sha256:" + createHash("sha256").update(JSON.stringify(manifest)).digest("hex");
  return resolve("https://parent.example/", {
    token: "parent",
    fetch: async (path) =>
      Response.json(
        path.endsWith("datapackage.json")
          ? { ...list, resources: [{ ...release, hash }] }
          : manifest,
      ),
  });
}
function endpoint(dir: string, token: string) {
  const fetch = vi.fn(async (path: string, init?: RequestInit) => {
    expect(new Headers(init?.headers).get("Authorization")).toBe("Bearer " + token);
    expect(path.startsWith(url)).toBe(true);
    const data = bytes(dir, path.slice(url.length));
    const range = /bytes=(\d+)-(\d+)/.exec(new Headers(init?.headers).get("range") ?? "");
    return new Response(
      init?.method === "HEAD"
        ? null
        : Uint8Array.from(range ? data.subarray(+range[1], +range[2] + 1) : data),
      { status: range ? 206 : 200, headers: { "content-length": String(data.length) } },
    );
  });
  return { fetch, token, url };
}

it("joins a direct pin to a different version at the same root and scopes tokens", async () => {
  const old = endpoint("rest-repo", "old");
  const current = endpoint("rest-repo", "current");
  const db = await connect({
    history: {
      from: await parent(),
      dependency: "history",
      trustedRoot: url,
      token: old.token,
      fetch: old.fetch,
    },
    current,
  });
  expect(db.datasets.history.version).toBe("1.0.0");
  expect(db.datasets.current.version).toBe("2.0.1");
  const query =
    'SELECT a.i FROM "history.main.gone" a JOIN "current.main.gone" b ON a.i=b.i ORDER BY a.i';
  for (let i = 0; i < 2; i++)
    expect((await (await db.query(query)).toArray()).map((row) => Number(row.i))).toEqual([
      5, 6, 7, 8, 9,
    ]);
  for (const { fetch } of [old, current])
    expect(fetch.mock.calls.filter(([path]) => path.endsWith("datapackage.json"))).toHaveLength(1);
});

it("uses exact comparisons and deletion vectors across datasets", async () => {
  const db = await connect({ a: endpoint("rest-repo", "a"), b: endpoint("precise", "b") });
  const join = 'FROM "a.geo.town" t JOIN "b.main.precise" p ON t.n=p.id';
  const rows = await (
    await db.query(
      "SELECT t.n,p.amount " + join + " WHERE p.amount = 1234567890123456.01 AND t.n < 5",
    )
  ).toArray();
  expect(rows).toEqual([{ n: 1n, amount: "1234567890123456.01" }]);
  await expect(db.query("SELECT SUM(p.amount) " + join)).rejects.toThrow(/precision/i);
});

it.each([
  { hash: "sha256:" + "0".repeat(64) },
  { version: "1.1.1" },
  { id: "01a2c99b-0ac3-764d-9f2b-71ce3cf4ee91" },
])("rejects a mismatched dependency %o", async (overrides) => {
  const { fetch, token } = endpoint("rest-repo", "test");
  await expect(
    connect({
      a: { from: await parent(overrides), dependency: "history", fetch, token, trustedRoot: url },
    }),
  ).rejects.toThrow(/pin mismatch/);
  expect(fetch).toHaveBeenCalledTimes(1);
});
it("rejects unknown, local and untrusted dependencies before contacting them", async () => {
  const from = await parent();
  const fetch = vi.fn();
  await expect(connect({ a: { from, dependency: "missing", fetch } })).rejects.toThrow(
    /Unknown dependency/,
  );
  await expect(
    connect({
      a: { from: await parent({ url: "file:///tmp/local/" }), dependency: "history", fetch },
    }),
  ).rejects.toThrow(/Local dependency/);
  for (const trustedRoot of [undefined, "https://elsewhere.example/"])
    await expect(
      connect({ a: { from, dependency: "history", trustedRoot, fetch, token: "private" } }),
    ).rejects.toThrow(/trustedRoot/);
  expect(fetch).not.toHaveBeenCalled();
});
it("checks aliases before table reads and reuses identical sources", async () => {
  const source = endpoint("rest-repo", "a");
  await expect(connect({})).rejects.toThrow(/alias/);
  await expect(connect({ "bad.name": source })).rejects.toThrow(/alias/);
  const db = await connect({ a: source, b: source });
  expect(source.fetch).toHaveBeenCalledTimes(3);
  for (const ref of ["a.town", "a..town", "missing.geo.town", "constructor.geo.town"])
    await expect(
      db.query('SELECT * FROM "a.geo.town" JOIN "' + ref + '" ON true'),
    ).rejects.toThrow();
  await expect(
    db.query('SELECT * FROM "a.geo.town"', { signal: AbortSignal.abort() }),
  ).rejects.toThrow();
  expect(source.fetch).toHaveBeenCalledTimes(3);
});

it("opens named sources with scoped registries and disallows names in dependency pins", async () => {
  const fetch = vi.fn(async (path: string) =>
    path.endsWith(".json")
      ? new Response(Uint8Array.from(bytes("rest-repo", path.split("/").at(-1)!)))
      : Response.json({}),
  );
  vi.stubGlobal("fetch", fetch);
  try {
    const db = await connect(
      {
        a: "owner/a@1.0.0",
        b: { url: "owner/b", registry: url },
        c: { url: "owner/c", registry: undefined },
      },
      { registry: "https://example.net/" },
    );
    expect(db.datasets.a.catalogUrl).toBe("https://example.net/owner/a/rest/" + pin.commit);
    expect(db.datasets.b.catalogUrl).toContain(url + "owner/b/rest/");
    expect(db.datasets.c.catalogUrl).toContain("https://example.net/owner/c/rest/");
    const single = await connect("owner/a@1.0.0");
    expect(single.catalogUrl).toBe("https://data.queria.io/datasets/owner/a/rest/" + pin.commit);
    fetch.mockClear();
    await expect((await parent({ url: "owner/data" })).dependencies()).rejects.toThrow(
      "invalid dataset URL",
    );
    expect(fetch).not.toHaveBeenCalled();
  } finally {
    vi.unstubAllGlobals();
  }
});

it("routes a generated three-part table reference through an exact CTE sum", async () => {
  const db = await connect({ data: endpoint("precise", "test") });
  const result = await db.query(`
    WITH src_1 AS (SELECT row_number() OVER () AS rid, src."amount" AS f0
      FROM "data"."main"."precise" AS src),
    b0 AS (SELECT 1 AS present, SUM(h.f0) AS c0 FROM (SELECT src_1.* FROM src_1) AS h)
    SELECT b0.c0 AS "amount" FROM b0`);
  expect(await result.toArray()).toEqual([{ amount: "-1234567890123442.98" }]);
});
