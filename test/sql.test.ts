import { readFile } from "node:fs/promises";
import { afterEach, expect, it, vi } from "vitest";
import { connect } from "../src/sql.js";
import { FdlError } from "../src/index.js";

const root = "https://example.org/lake/";
function serve(rewrite?: (key: string, data: Buffer) => Buffer) {
  const keys: string[] = [];
  vi.stubGlobal("fetch", async (input: string, init: RequestInit = {}) => {
    const path = String(input);
    expect(path.startsWith(root)).toBe(true);
    expect(init.redirect).toBe("error");
    const headers = new Headers(init.headers);
    expect(headers.get("authorization")).toBe("Bearer test");
    const key = path.slice(root.length);
    keys.push(key);
    const file = await readFile(new URL("./fixture/rest-repo/" + key, import.meta.url));
    const data = rewrite?.(key, file) ?? file;
    if (init.method === "HEAD")
      return new Response(null, { headers: { "content-length": String(data.length) } });
    const range = /^bytes=(\d+)-(\d*)$/.exec(headers.get("range") ?? "");
    const body = range
      ? data.subarray(Number(range[1]), range[2] ? Number(range[2]) + 1 : undefined)
      : data;
    return new Response(Uint8Array.from(body), { status: range ? 206 : 200 });
  });
  return keys;
}
afterEach(() => vi.unstubAllGlobals());

it("pins the version and reuses config and Avro across authenticated queries", async () => {
  const keys = serve();
  const db = await connect(root, { version: "^2", token: "test" });
  expect(db.version).toBe("2.0.1");
  expect(keys).toEqual(["datapackage.json", "rest/" + db.commit + "/v1/config"]);
  const sql = 'SELECT i FROM "main.gone" ORDER BY i';
  expect((await (await db.query(sql)).toArray()).map((r) => Number(r.i))).toEqual([5, 6, 7, 8, 9]);
  expect(keys.some((k) => k.endsWith(".puffin"))).toBe(true);
  expect(keys.some((k) => k.endsWith(".avro"))).toBe(true);
  const before = keys.length;
  const result = await db.query('SELECT i FROM "main.gone" WHERE i >= 8');
  expect([...(await result.toColumns()).columns.i!.values]).toEqual([8n, 9n]);
  expect(keys.slice(before).some((k) => k.endsWith(".avro"))).toBe(false);
  expect(keys.filter((k) => k.startsWith("datapackage"))).toEqual(["datapackage.json"]);
  expect((await db.describe())["fdl:commit"]).toBe(db.commit);
});
it("handles historical snapshots, empty tables and schema evolution", async () => {
  serve();
  const old = await connect(root, { version: "1.0.0", token: "test" });
  expect(await (await old.query('SELECT i FROM "main.gone"')).toArray()).toHaveLength(10);
  const db = await connect(root, { token: "test" });
  expect(await (await db.query('SELECT x FROM "main.empty"')).toArray()).toEqual([]);
  const rows = await (await db.query('SELECT b, c FROM "main.renamed" ORDER BY b')).toArray();
  expect(rows.map((r) => Number(r.b))).toEqual(Array.from({ length: 13 }, (_, i) => i));
  expect(rows.map((r) => r.c)).toEqual([...Array(12).fill(null), "x"]);
});
it("supports grouped SQL and streams projections", async () => {
  serve();
  const db = await connect(root, { token: "test" });
  const sums = await (
    await db.query(
      'SELECT local_government_code, SUM(n) AS total FROM "geo.town" GROUP BY local_government_code ORDER BY local_government_code',
    )
  ).toColumns();
  expect(sums.rows).toBe(10);
  expect(Number(sums.columns.total!.values[0])).toBe(499500);
  let n = 0;
  for await (const batch of (await db.query('SELECT n FROM "geo.town"')).batches()) {
    expect(batch.columns.n!.values).toBeInstanceOf(BigInt64Array);
    n += batch.rows;
  }
  expect(n).toBe(10000);
});
it("rejects out-of-scope manifest URLs before sending the token", async () => {
  const keys = serve((key, data) =>
    key.endsWith("/tables/gone")
      ? Buffer.from(data.toString().replaceAll(root, "https://other.example/"))
      : data,
  );
  const db = await connect(root, { token: "test" });
  await expect(db.query('SELECT i FROM "main.gone"')).rejects.toThrow(FdlError);
  expect(keys).toHaveLength(3);
});
it("does not execute writes or start an aborted query", async () => {
  const keys = serve();
  const db = await connect(root, { token: "test" });
  await expect(db.query('DELETE FROM "main.gone"')).rejects.toThrow();
  await expect(
    db.query('SELECT i FROM "main.gone"', { signal: AbortSignal.abort() }),
  ).rejects.toThrow();
  expect(keys).toHaveLength(2);
});

it("joins two tables from the same commit with position deletes applied", async () => {
  serve();
  const db = await connect(root, { token: "test" });
  const result = await db.query(`
    SELECT g.i AS id, r.b AS value_b
    FROM "main.gone" AS g JOIN "main.renamed" AS r ON g.i = r.b
    ORDER BY g.i
  `);
  expect((await result.toArray()).map((r) => [Number(r.id), Number(r.value_b)])).toEqual(
    [5, 6, 7, 8, 9].map((i) => [i, i]),
  );
});
