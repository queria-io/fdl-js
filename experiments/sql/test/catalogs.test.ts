import { existsSync, readFileSync } from "node:fs";
import { collect, restCatalogConnect } from "icebird";
import { afterEach, expect, it, vi } from "vitest";
import { queryCatalogs } from "../src/catalogs.js";

const root = "https://example.org/lake/";
const catalogs = {
  a: root + "rest/01a2c94b-7726-76f8-8920-da05260c7464",
  b: root + "rest/01a2c99b-136b-722c-8a55-700784dbf003",
  unused: root + "missing",
};
function serve() {
  const calls: string[] = [];
  vi.stubGlobal("fetch", async (url: string, init: RequestInit = {}) => {
    calls.push(url);
    const key = url.slice(root.length);
    const file = ["rest-repo", "precise"]
      .map((dir) => new URL("../../../test/fixture/" + dir + "/" + key, import.meta.url))
      .find((f) => existsSync(f));
    if (!file) throw new Error(url);
    const buf = readFileSync(file);
    const range = /bytes=(\d+)-(\d*)/.exec(new Headers(init.headers).get("range") ?? "");
    const body = range
      ? buf.subarray(Number(range[1]), range[2] ? Number(range[2]) + 1 : undefined)
      : buf;
    return new Response(Uint8Array.from(body), {
      status: range ? 206 : 200,
      headers: { "content-length": String(body.length) },
    });
  });
  return calls;
}
afterEach(() => vi.unstubAllGlobals());

it("joins two REST catalogs, honors deletes and skips unused aliases", async () => {
  const calls = serve();
  const rows = await collect(
    await queryCatalogs({
      catalogs,
      query:
        'SELECT t.n FROM "a.geo.town" t JOIN "b.main.precise" p ON t.n=p.id WHERE t.n < 4 ORDER BY t.n',
    }),
  );
  expect(rows).toEqual([{ n: 0n }, { n: 1n }, { n: 3n }]);
  expect(calls.filter((url) => url.endsWith("/config"))).toHaveLength(2);
  expect(calls.some((url) => url.includes("missing"))).toBe(false);
});
it("shares one connection across tables and accepts existing contexts", async () => {
  const calls = serve();
  const query = 'SELECT t.n FROM "a.geo.town" t JOIN "a.main.nested" s ON t.n=s.id ORDER BY t.n';
  for (const a of [catalogs.a, await restCatalogConnect({ url: catalogs.a })]) {
    expect(await collect(await queryCatalogs({ catalogs: { a }, query }))).toEqual([
      { n: 1n },
      { n: 2n },
    ]);
  }
  expect(calls.filter((url) => url.endsWith("/config"))).toHaveLength(2);
});
it("validates every name and checks cancellation before sending requests", async () => {
  const calls = serve();
  for (const ref of ["b.table", "x.main.table", "constructor.main.table", "a..table"]) {
    await expect(
      queryCatalogs({ catalogs, query: 'SELECT * FROM "a.geo.town" JOIN "' + ref + '" ON true' }),
    ).rejects.toThrow(/Unknown catalog|Expected/);
  }
  await expect(
    queryCatalogs({ catalogs, query: 'SELECT * FROM "a.geo.town"', signal: AbortSignal.abort() }),
  ).rejects.toThrow();
  expect(calls).toHaveLength(0);
});

it.each([
  'SELECT id FROM "b.main.precise" WHERE amount = 1234567890123456.01',
  "SELECT id FROM \"b.main.precise\" WHERE stamp > timestamp '1969-12-31 23:59:59.999999'",
  'SELECT SUM(amount) FROM "b.main.precise"',
  'SELECT MAX(instant) FROM "b.main.precise"',
  'SELECT t.n FROM "a.geo.town" t JOIN "b.main.precise" p ON t.n=p.amount',
  'SELECT t.n FROM "a.geo.town" t JOIN "b.main.precise" p ON t.n=p.stamp',
])("fails before scanning lossy values: %s", async (query) => {
  const calls = serve();
  await expect(queryCatalogs({ catalogs, query })).rejects.toThrow(/precision/i);
  expect(calls.every((url) => url.startsWith(root + "rest/"))).toBe(true);
});

it("keeps tokens and injected fetch scoped to each endpoint including object reads", async () => {
  serve();
  const read = globalThis.fetch;
  vi.stubGlobal(
    "fetch",
    vi.fn(() => {
      throw new Error("unexpected global request");
    }),
  );
  const signal = new AbortController().signal;
  const seen: string[] = [];
  const endpoint = (token: string) => ({
    url: catalogs.a,
    token,
    fetch: (url: string, init?: RequestInit) => {
      expect(new Headers(init?.headers).get("authorization")).toBe("Bearer " + token);
      expect(init?.signal).toBe(signal);
      seen.push(token + ":" + url);
      return read(url, init);
    },
  });
  const rows = await collect(
    await queryCatalogs({
      catalogs: { a: endpoint("one"), b: endpoint("two") },
      signal,
      query:
        'SELECT t.n FROM "a.geo.town" t JOIN "b.geo.town" s ON t.n=s.n WHERE t.n IN (1,2) ORDER BY t.n',
    }),
  );
  expect(rows).toEqual([{ n: 1n }, { n: 2n }]);
  for (const token of ["one", "two"]) {
    const calls = seen.filter((key) => key.startsWith(token + ":"));
    expect(calls.some((key) => key.endsWith("/config"))).toBe(true);
    expect(calls.some((key) => key.endsWith(".parquet"))).toBe(true);
  }
});

it("aborts an in-flight table request on a supplied context", async () => {
  serve();
  const ctx = await restCatalogConnect({ url: catalogs.a });
  const controller = new AbortController();
  vi.stubGlobal("fetch", async (_url: string, init: RequestInit) => {
    expect(init.signal).toBe(controller.signal);
    controller.abort(new Error("cancel load"));
    init.signal?.throwIfAborted();
  });
  await expect(
    queryCatalogs({
      catalogs: { a: ctx },
      query: 'SELECT n FROM "a.geo.town"',
      signal: controller.signal,
    }),
  ).rejects.toThrow("cancel load");
  expect(ctx.requestInit?.signal).toBeUndefined();
});
