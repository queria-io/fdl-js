import { readFileSync } from "node:fs";
import { expect, it } from "vitest";
import { connectCatalog, icebergResolver, type Fetch } from "../src/index.js";

const root = "https://example.org/lake/";
const commit = "01a2c94b-1549-7234-8594-079f990ffcd5";
const origin = "01a2c94b-1549-74eb-84de-7930de29c284";
const url = root + "rest/" + commit;
const pinned = root + "catalog/" + commit + "/main.widened";
const shared = root + "catalog/shared/" + origin + "/m.wid";
const endpoint = url + "/v1/namespaces/m/tables/wid";
const metadata = shared + "/metadata/";

function serve(
  rewrite = (text: string) => text,
  table: "widened" | "nested" | "empty" = "widened",
) {
  const alias = { widened: "wid", nested: "ns", empty: "e" }[table];
  const endpoint = url + "/v1/namespaces/m/tables/" + alias;
  const pinned = root + "catalog/" + commit + "/main." + table;
  const shared = root + "catalog/shared/" + origin + "/m." + alias;
  const metadata = shared + "/metadata/";
  const calls: string[] = [];
  const fetch: Fetch = async (path) => {
    calls.push(path);
    const source = path
      .replace(endpoint, url + "/v1/namespaces/main/tables/" + table)
      .replace(shared, pinned);
    const bytes = readFileSync(
      new URL("./fixture/rest-repo/" + source.slice(root.length), import.meta.url),
    );
    if (path === endpoint)
      return new Response(rewrite(bytes.toString().replaceAll(pinned, shared)));
    if (path === metadata + "snap-1.avro") {
      // The two locations occupy the same number of bytes in this uncompressed Avro list.
      expect(shared.length).toBe(pinned.length);
      expect(bytes.indexOf(pinned)).toBeGreaterThan(0);
      bytes.write(shared, bytes.indexOf(pinned));
    }
    return new Response(Uint8Array.from(bytes));
  };
  return { calls, fetch };
}

it.each([true, false])(
  "reads a shared table twice through Icebird (prefetch %s)",
  async (prefetchMetadata) => {
    const { calls, fetch } = serve();
    const db = await connectCatalog(url, { fetch, prefetchMetadata });
    const query = async () => (await db.query('SELECT a FROM "m.wid"')).toArray();
    const rows = await query();
    const original = await connectCatalog(url, { fetch: serve().fetch });
    expect(rows).toEqual(await (await original.query('SELECT a FROM "main.widened"')).toArray());
    expect(rows).toHaveLength(1);
    expect(await query()).toEqual(rows);
    expect(calls.filter((path) => path.startsWith(shared))).toEqual([
      metadata + "snap-1.avro",
      metadata + "data.avro",
    ]);
  },
);
it.each([
  (s: string) => s.replaceAll(origin, origin.toUpperCase()),
  (s: string) => s.replaceAll(origin, origin.replace("1549", "1548")),
  (s: string) => s.replace('"last-updated-ms":1798673470793', '"last-updated-ms":1'),
  (s: string) => s.replace('"sequence-number":1798673470793', '"sequence-number":1'),
  (s: string) => s.replaceAll(origin, origin.replace("-74eb", "-44eb")),
  (s: string) => s.replaceAll(shared, shared.replace(root, "https://elsewhere.org/")),
  (s: string) => s.replaceAll("m.wid", "m.other"),
  (s: string) => s.replaceAll("m.wid", "m%2ewid"),
  (s: string) => s.replaceAll("m.wid", "m.other/../m.wid"),
  (s: string) => s.replace(shared, pinned),
  (s: string) => s.replace("v1.metadata.json", "v1.metadata.json?key=x"),
  (s: string) => s.replace("snap-1.avro", "data.avro"),
  (s: string) => s.replace('"operation":', '"total-delete-files":"1","operation":'),
  (s: string) => s.replace('"int"', '"geometry(CRS84)"'),
])("rejects unsafe shared metadata before requesting Avro %#", async (rewrite) => {
  const { calls, fetch } = serve(rewrite);
  const resolver = await icebergResolver(url, { fetch, prefetchMetadata: false });
  await expect(resolver.load("m.wid")).rejects.toThrow(/Invalid shared|outside pinned commit/);
  expect(calls).toEqual([url + "/v1/config", endpoint]);
});
it("allows only the two named shared manifests after REST validation", async () => {
  const { calls, fetch } = serve();
  const resolver = await icebergResolver(url, { fetch, prefetchMetadata: false });
  await expect(resolver.reader(metadata + "data.avro")).rejects.toThrow();
  await resolver.load("m.wid");
  for (const path of [
    pinned + "/metadata/data.avro",
    metadata.replace(origin, commit) + "data.avro",
    metadata.replace("m.wid", "m.other") + "data.avro",
    metadata + "deletes.avro",
    metadata + "vector.puffin",
    pinned + "/metadata/file.puffin",
    metadata + "data%2eavro",
    metadata + "../metadata/data.avro",
    metadata + "data.avro#x",
  ]) {
    await expect(resolver.reader(path)).rejects.toThrow();
  }
  expect(calls).toEqual([url + "/v1/config", endpoint]);
});

it("opens shared nested tables and rejects a nested geometry before Avro", async () => {
  const db = await connectCatalog(url, { fetch: serve(undefined, "nested").fetch });
  const rows = await (await db.query('SELECT * FROM "m.ns"')).toArray();
  expect(rows).toHaveLength(1);
  const original = await connectCatalog(url, { fetch: serve().fetch });
  expect(rows).toEqual(await (await original.query('SELECT * FROM "main.nested"')).toArray());
  const bad = serve((s) => s.replace('"type":"string"', '"type":"geometry(CRS84)"'), "nested");
  const resolver = await icebergResolver(url, { fetch: bad.fetch, prefetchMetadata: false });
  await expect(resolver.load("m.ns")).rejects.toThrow(/Invalid shared/);
  expect(bad.calls).toHaveLength(2);
});

it("stops predicting private paths after a shared binding is confirmed", async () => {
  const fixture = serve();
  const db = await connectCatalog(url, { fetch: fixture.fetch, prefetchMetadata: true });
  await (await db.query('SELECT a FROM "m.wid"')).toArray();
  fixture.calls.length = 0;
  await (await db.query('SELECT a FROM "main.widened"')).toArray();
  expect(fixture.calls[0]).toBe(url + "/v1/namespaces/main/tables/widened");
});

it("reads an empty shared table with its schema", async () => {
  const { fetch } = serve(undefined, "empty");
  const db = await connectCatalog(url, { fetch });
  const result = await db.query('SELECT * FROM "m.e"');
  expect(result.columns).toEqual(["x"]);
  expect(await result.toArray()).toEqual([]);
});

it("reads through a later commit without opening the origin's REST catalog", async () => {
  const later = root + "rest/01a2c94b-4cd5-768b-a864-e3c97e161012";
  const fixture = serve();
  const db = await connectCatalog(later, {
    fetch(path, init) {
      if (path.startsWith(root + "rest/")) expect(path.startsWith(later + "/")).toBe(true);
      return fixture.fetch(path.replace(later, url), init);
    },
  });
  expect(await (await db.query('SELECT a FROM "m.wid"')).toArray()).toHaveLength(1);
  expect(db.catalogUrl).toBe(later);
});

it("does not fall back to the private catalog when shared data is missing", async () => {
  const fixture = serve();
  const db = await connectCatalog(url, {
    async fetch(path, init) {
      if (path === metadata + "data.avro") return new Response(null, { status: 404 });
      return fixture.fetch(path, init);
    },
  });
  await expect(async () => (await db.query('SELECT a FROM "m.wid"')).toArray()).rejects.toThrow();
  expect(fixture.calls.some((path) => path.startsWith(pinned))).toBe(false);
});
