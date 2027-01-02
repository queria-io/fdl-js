import { readFileSync } from "node:fs";
import { readFile } from "node:fs/promises";
import { afterEach, describe, expect, it, vi } from "vitest";
import { connect, connectCatalog } from "../src/sql.js";
import { FdlError } from "../src/index.js";

const root = "https://example.org/lake/";
function serve(rewrite?: (key: string, data: Buffer) => Buffer, fixtureDir = "rest-repo") {
  const keys: string[] = [];
  vi.stubGlobal("fetch", async (input: string, init: RequestInit = {}) => {
    const path = String(input);
    expect(path.startsWith(root)).toBe(true);
    expect(init.redirect).toBe("manual");
    const headers = new Headers(init.headers);
    expect(headers.get("authorization")).toBe("Bearer test");
    const key = path.slice(root.length);
    keys.push(key);
    const file = await readFile(new URL("./fixture/" + fixtureDir + "/" + key, import.meta.url));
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
  expect(keys).toEqual([
    "datapackage.json",
    "datapackage-" + db.commit + ".json",
    "rest/" + db.commit + "/v1/config",
  ]);
  const sql = 'SELECT i FROM "main.gone" ORDER BY i';
  expect((await (await db.query(sql)).toArray()).map((r) => Number(r.i))).toEqual([5, 6, 7, 8, 9]);
  expect(keys.some((k) => k.endsWith(".puffin"))).toBe(true);
  expect(keys.some((k) => k.endsWith(".avro"))).toBe(true);
  const before = keys.length;
  const result = await db.query('SELECT i FROM "main.gone" WHERE i >= 8');
  expect([...(await result.toColumns()).columns.i!.values]).toEqual([8n, 9n]);
  expect(keys.slice(before).some((k) => k.endsWith(".avro"))).toBe(false);
  expect(keys.filter((k) => k.startsWith("datapackage"))).toEqual([
    "datapackage.json",
    "datapackage-" + db.commit + ".json",
  ]);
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
  expect(keys).toHaveLength(4);
});
it("does not execute writes or start an aborted query", async () => {
  const keys = serve();
  const db = await connect(root, { token: "test" });
  await expect(db.query('DELETE FROM "main.gone"')).rejects.toThrow();
  await expect(
    db.query('SELECT i FROM "main.gone"', { signal: AbortSignal.abort() }),
  ).rejects.toThrow();
  expect(keys).toHaveLength(3);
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

it("uses an injected fetch throughout a query without touching global fetch", async () => {
  const keys = serve();
  const local = globalThis.fetch;
  vi.stubGlobal("fetch", () => {
    throw new Error("network disabled");
  });
  const db = await connect(root, { token: "test", fetch: local });
  await db.describe();
  const rows = await (await db.query('SELECT i FROM "main.gone"')).toArray();
  expect(rows).toHaveLength(5);
  for (const suffix of ["/config", "/tables/gone", ".avro", ".puffin", ".parquet"])
    expect(
      keys.some((k) => k.endsWith(suffix)),
      suffix,
    ).toBe(true);
});

describePrecision();

function describePrecision() {
  for (const type of [
    "decimal(38, 10)",
    "timestamp",
    "timestamptz",
    "timestamp_ns",
    "timestamptz_ns",
  ]) {
    it("rejects lossy " + type + " expressions before opening manifests", async () => {
      const keys = serve((key, data) =>
        key.endsWith("/tables/gone")
          ? Buffer.from(data.toString().replace('"type":"long"', '"type":"' + type + '"'))
          : data,
      );
      const db = await connect(root, { token: "test" });
      for (const sql of [
        type.startsWith("decimal")
          ? 'SELECT avg(i) AS total FROM "main.gone"'
          : 'SELECT sum(i) AS total FROM "main.gone"',
        'WITH a AS (SELECT i FROM "main.gone") SELECT max(i) FROM a',
        'SELECT g.i FROM "main.gone" g JOIN "main.gone" h USING (i)',
      ])
        await expect(db.query(sql), sql).rejects.toThrow(/precision/);
      expect(keys.some((k) => k.endsWith(".avro"))).toBe(false);
    });
  }
}
it("reads safe columns even with a precision-sensitive sibling", async () => {
  serve((key, data) =>
    key.endsWith("/tables/town")
      ? Buffer.from(data.toString().replace('"type":"string"', '"type":"timestamp"'))
      : data,
  );
  const db = await connect(root, { token: "test" });
  expect(await (await db.query('SELECT n FROM "geo.town" LIMIT 1')).toArray()).toEqual([{ n: 0n }]);
  await expect(db.query("SELECT TIMESTAMP '2025-01-01 00:00:00.000001'")).rejects.toThrow(
    /precision/,
  );
});
/** The ids DuckDB answers for each condition, as a bit per id in hexadecimal */
const reference: { where: string; ids: string }[] = JSON.parse(
  readFileSync(new URL("./fixture/precise/reference.json", import.meta.url), "utf8"),
);
const idsOf = (hex: string) => {
  const bits = BigInt(`0x${hex}`);
  return Array.from({ length: 3001 }, (_, id) => id).filter((id) => (bits >> BigInt(id)) & 1n);
};
/** The rows the fixture holds, as test/make-precise-fixture.sh makes them */
const DELETED = [2, 1501, 2999];
const fixture = Array.from({ length: 3001 }, (_, id) => id)
  .filter((id) => !DELETED.includes(id))
  .map((id) => {
    const sign = id % 2 === 0 ? "-" : "";
    return {
      id,
      amount: id % 19 === 0 ? null : `${sign}1234567890123456.${String(id % 100).padStart(2, "0")}`,
      wide:
        id % 23 === 0
          ? null
          : `${sign}1234567890123456789012345678.${String(id % 1000).padStart(10, "0")}`,
      stamp: id % 29 === 0 ? null : Math.floor((id - 1501) / 1000),
      instant: id % 31 === 0 ? null : Math.floor((1709200862123456 + id) / 1000),
    };
  });
const select = async (sql: string) => {
  serve(undefined, "precise");
  const db = await connect(root, { token: "test" });
  return (await db.query(sql)).toArray();
};

it.each(reference)("answers as DuckDB does: $where", async ({ where, ids }) => {
  const rows = await select(`SELECT id FROM "main.precise" WHERE ${where} ORDER BY id`);
  expect(rows.map((r) => Number(r["id"]))).toEqual(idsOf(ids));
});

it("returns decimals as exact strings and timestamps as dates", async () => {
  const rows = await select('SELECT * FROM "main.precise" ORDER BY id');
  const time = (v: unknown) => (v instanceof Date ? v.getTime() : v);
  expect(
    rows.map((r) => ({
      id: Number(r["id"]),
      amount: r["amount"],
      wide: r["wide"],
      stamp: time(r["stamp"]),
      instant: time(r["instant"]),
    })),
  ).toEqual(fixture);
});

it("groups, orders and renames exact columns", async () => {
  expect(
    await select(
      'SELECT amount AS a, count(*) AS n FROM "main.precise" WHERE amount > 1234567890123456.97 GROUP BY amount ORDER BY amount DESC',
    ),
  ).toEqual([{ a: "1234567890123456.99", n: 27 }]);
});

it.each([
  'SELECT sum(amount) FROM "main.precise"',
  'SELECT amount * 2 FROM "main.precise"',
  'SELECT id FROM "main.precise" WHERE amount + 1 > 2',
  'SELECT id FROM "main.precise" WHERE amount = id',
  'SELECT id FROM "main.precise" WHERE amount = wide',
  'SELECT id FROM "main.precise" WHERE amount = 1.001',
  "SELECT id FROM \"main.precise\" WHERE stamp = 'yesterday'",
  'SELECT id FROM (SELECT * FROM "main.precise")',
])("refuses what it cannot answer exactly: %s", async (sql) => {
  await expect(select(sql)).rejects.toThrow(FdlError);
});

it("refuses a table the version lacks", async () => {
  await expect(select('SELECT * FROM "main.nope"')).rejects.toThrow(/nope/);
});

it("returns the same exact columns and dates through both vector outputs", async () => {
  const keys = serve(undefined, "precise");
  const db = await connect(root, { token: "test" });
  const sql = 'SELECT wide AS w, stamp FROM "main.precise" WHERE id = 1';
  const columns = await (await db.query(sql)).toColumns();
  expect(columns.columns.w.values).toEqual(["1234567890123456789012345678.0000000001"]);
  expect(columns.columns.stamp.values).toEqual([new Date(-2)]);
  const batches = [];
  for await (const batch of (await db.query(sql)).batches()) batches.push(batch);
  expect(batches).toEqual([columns]);
  expect(keys.some((k) => k.endsWith(".puffin"))).toBe(true);
  expect(keys.filter((k) => k.endsWith(".json"))).toEqual([
    "datapackage.json",
    "datapackage-" + db.commit + ".json",
  ]);
});
it("lists a timestamp without the exact path, also across a join", async () => {
  const stamps = fixture.map(({ id, stamp }) => ({ id, stamp }));
  const shown = (rows: Record<string, unknown>[]) =>
    rows.map((r) => ({
      id: Number(r["id"]),
      stamp: r["stamp"] instanceof Date ? r["stamp"].getTime() : r["stamp"],
    }));
  expect(shown(await select('SELECT id, stamp FROM "main.precise" ORDER BY id'))).toEqual(stamps);
  expect(
    shown(
      await select(
        'SELECT p.id, p.stamp FROM "main.precise" p JOIN "main.precise" q ON p.id = q.id ORDER BY p.id',
      ),
    ),
  ).toEqual(stamps);
});
it("joins tables on the exact path when each exact column is in one of them", async () => {
  // main.other is main.precise with its exact columns renamed, main.copy is the same table again
  const fetch = async (input: string, init: RequestInit = {}) => {
    const key = input.slice(root.length);
    const file = await readFile(
      new URL(
        "./fixture/precise/" + key.replace(/\/tables\/(other|copy)$/, "/tables/precise"),
        import.meta.url,
      ),
    );
    const data = key.endsWith("/tables/other")
      ? Buffer.from(
          file.toString().replace(/"name":"(amount|wide|stamp|instant)"/g, '"name":"$1_b"'),
        )
      : file;
    if (init.method === "HEAD")
      return new Response(null, { headers: { "content-length": String(data.length) } });
    const range = /^bytes=(\d+)-(\d*)$/.exec(new Headers(init.headers).get("range") ?? "");
    const body = range
      ? data.subarray(Number(range[1]), range[2] ? Number(range[2]) + 1 : undefined)
      : data;
    return new Response(Uint8Array.from(body), { status: range ? 206 : 200 });
  };
  const db = await connect(root, { fetch });
  const rows = async (sql: string) => (await db.query(sql)).toArray();
  const wanted = fixture.filter((r) => r.id < 40);
  const join = 'FROM "main.precise" p JOIN "main.other" q ON p.id = q.id';
  expect(
    (
      await rows(
        `SELECT p.id, p.amount, q.wide_b AS w, q.stamp_b ${join} WHERE p.id < 40 ORDER BY p.id`,
      )
    ).map((r) => ({
      amount: r["amount"],
      wide: r["w"],
      stamp: r["stamp_b"] instanceof Date ? r["stamp_b"].getTime() : r["stamp_b"],
    })),
  ).toEqual(wanted.map(({ amount, wide, stamp }) => ({ amount, wide, stamp })));
  expect(await rows(`SELECT count(*) AS n ${join} WHERE q.amount_b > 1234567890123456.97`)).toEqual(
    [{ n: 27 }],
  );
  expect(await rows(`SELECT count(*) AS n ${join} AND p.amount = q.amount_b`)).toEqual([
    { n: fixture.filter((r) => r.amount !== null).length },
  ]);
  for (const sql of [
    `SELECT * ${join} WHERE p.amount > 1`,
    'SELECT p.amount FROM "main.precise" p JOIN "main.other" q USING (id)',
    'SELECT p.amount FROM "main.precise" p JOIN "main.copy" q ON p.id = q.id',
    `SELECT p.amount + q.amount_b ${join}`,
  ])
    await expect(rows(sql), sql).rejects.toThrow(/precision/);
});
it("skips the files and row groups that cannot match, and reads a small file once", async () => {
  const keys = serve(undefined, "precise");
  const read = async (sql: string) => {
    const db = await connect(root, { token: "test" });
    const from = keys.length;
    const rows = await (await db.query(sql)).toArray();
    return {
      rows,
      files: keys.slice(from).filter((k) => /\/precise\/[^/]*(?<!-delete)\.parquet$/.test(k)),
    };
  };
  const all = await read('SELECT id FROM "main.precise" WHERE amount > 0');
  expect(new Set(all.files).size).toBe(2);
  expect(all.files).toHaveLength(2);
  const one = await read('SELECT id FROM "main.precise" WHERE amount > 0 AND id = 7');
  expect(one.rows).toEqual([{ id: 7n }]);
  expect(one.files).toHaveLength(1);
  const none = await read('SELECT id FROM "main.precise" WHERE amount > 0 AND id > 5000');
  expect(none).toEqual({ rows: [], files: [] });
});
it("groups distinct microseconds before projecting results", async () => {
  expect(
    await select('SELECT count(*) AS n FROM "main.precise" WHERE id IN (3,4) GROUP BY stamp'),
  ).toEqual([{ n: 1 }, { n: 1 }]);
});
it.each([
  'SELECT avg(amount) FROM "main.precise"',
  'SELECT max(stamp) FROM "main.precise"',
  'SELECT sum(p.wide) FROM "main.precise" p',
  'SELECT amount AS a FROM "main.precise" GROUP BY amount HAVING a > 1234567890123456.97',
  "SELECT id FROM \"main.precise\" WHERE stamp = timestamp '2026-02-29'",
])("fails closed on %s", async (sql) => {
  await expect(select(sql)).rejects.toThrow(FdlError);
});

it("rejects a moving catalog before authenticating", async () => {
  const keys = serve();
  await expect(connectCatalog(root + "rest/latest", { token: "test" })).rejects.toThrow(/pinned/);
  expect(keys).toEqual([]);
});

it("rejects a table from another commit of the same package", async () => {
  const keys = serve((key, data) => {
    const commit = key.split("/")[1];
    return commit && key.endsWith("/tables/gone")
      ? Buffer.from(data.toString().replaceAll(commit, "01a2c9e9-c0f9-76b3-a17b-e9c68eb37c54"))
      : data;
  });
  const db = await connect(root, { token: "test" });
  await expect(db.query('SELECT i FROM "main.gone"')).rejects.toThrow(/outside pinned commit/);
  expect(keys.some((key) => key.endsWith(".avro"))).toBe(false);
});

it("reuses the snapshot for changed filters and revalidates on reconnect", async () => {
  const keys = serve();
  const db = await connect(root, { version: "^2", token: "test" });
  const sql = 'SELECT i FROM "main.gone" WHERE i >= ';
  expect(await (await db.query(sql + "5")).toArray()).toHaveLength(5);
  const count = keys.length;
  expect(await (await db.query(sql + "9")).toArray()).toHaveLength(1);
  expect(keys.slice(count)).toEqual([]);
  const reopened = await connectCatalog(db.catalogUrl!, { token: "test" });
  await (await reopened.query(sql + "9")).toArray();
  expect(keys.slice(count).some((key) => key.endsWith(".parquet"))).toBe(true);
});

it("keeps deletes and filtering intact with range coalescing enabled", async () => {
  serve();
  const options = { token: "test", coalesceRanges: true };
  const db = await connect(root, options);
  const pinned = await connectCatalog(db.catalogUrl!, options);
  const multi = await connect({ lake: { url: root, ...options } });
  for (const connection of [db, pinned, multi]) {
    const table = connection === multi ? "lake.main.gone" : "main.gone";
    const result = await connection.query(`SELECT i FROM "${table}" WHERE i < 7 ORDER BY i`);
    expect((await result.toArray()).map((r) => Number(r.i))).toEqual([5, 6]);
  }
});

it("paginates a pinned table across files with filters and falls back for deletes", async () => {
  serve();
  const plain = await connect(root, { token: "test" });
  const cached = await connectCatalog(plain.catalogUrl!, { token: "test", sortCacheBytes: 4096 });
  for (const sql of [
    'SELECT * FROM "main.renamed" ORDER BY b DESC LIMIT 8 OFFSET 2',
    'SELECT c FROM "main.renamed" ORDER BY b LIMIT 3 OFFSET 10',
    'SELECT b FROM "main.renamed" ORDER BY b LIMIT 3 OFFSET 20',
    'SELECT b FROM "main.renamed" WHERE b > 3 ORDER BY b DESC LIMIT 4',
    'SELECT c FROM "main.renamed" WHERE b > 3 ORDER BY b LIMIT 3 OFFSET 2',
    'SELECT b FROM "main.renamed" WHERE b < 5 ORDER BY b DESC LIMIT 3',
    'SELECT i FROM "main.gone" ORDER BY i LIMIT 8',
    'SELECT x FROM "main.empty" ORDER BY x LIMIT 10',
  ])
    expect(await (await cached.query(sql)).toArray()).toEqual(
      await (await plain.query(sql)).toArray(),
    );
});

describe("exact decimal aggregates", () => {
  const total = (where: string, column = "amount") =>
    select(`
    WITH source AS (
      SELECT row_number() OVER () AS rid, p."${column}" AS f0, p.id AS f1
      FROM "main.precise" AS p
    ), totals AS (
      SELECT 1 AS present, SUM(h.f0) AS c0
      FROM (SELECT source.* FROM source WHERE ${where}) AS h
    ) SELECT totals.c0 AS "revenue" FROM totals`);
  it("sums signed decimals, excluding deleted rows and NULLs", async () => {
    expect(await total("f1 <= 4")).toEqual([{ revenue: "1234567890123456.00" }]);
    expect(await total("f1 IN (1, 3, 5, 7, 9, 11, 13, 15)")).toEqual([
      { revenue: "9876543120987648.64" },
    ]);
    expect(await total("f1 IN (1, 3)", "wide")).toEqual([
      { revenue: "2469135780246913578024691356.0000000004" },
    ]);
  });
  it("keeps the exact total in column output", async () => {
    serve(undefined, "precise");
    const db = await connect(root, { token: "test" });
    const result = await db.query(
      'SELECT SUM(p.amount) AS total FROM "main.precise" p WHERE id IN (1, 3)',
    );
    expect((await result.toColumns()).columns.total.values).toEqual(["2469135780246912.04"]);
  });
  it("returns NULL for all null or empty input", async () => {
    expect(await total("f1 = 0")).toEqual([{ revenue: null }]);
    expect(await total("f1 < 0")).toEqual([{ revenue: null }]);
  });
  it("preserves scale across grouping, sorting by dimension and lag", async () => {
    const sql = `WITH s AS (SELECT id AS yr, amount AS f FROM "main.precise" WHERE id IN (1,3)),
      b AS (SELECT d, SUM(h.f) AS c FROM (SELECT s.*, s.yr AS d FROM s) AS h GROUP BY d)
      SELECT b.d AS yr, b.c AS revenue FROM b`;
    expect(await select(sql + " ORDER BY yr")).toEqual([
      { yr: 1n, revenue: "1234567890123456.01" },
      { yr: 3n, revenue: "1234567890123456.03" },
    ]);
    expect(
      await select(
        `SELECT yr, LAG(revenue) OVER (ORDER BY yr) AS prev FROM (${sql}) t ORDER BY yr`,
      ),
    ).toEqual([
      { yr: 1n, prev: null },
      { yr: 3n, prev: "1234567890123456.01" },
    ]);
  });
  it.each([
    "a + 1 AS x FROM t",
    "AVG(a) AS x FROM t",
    "SUM(a) AS x FROM t",
    "a FROM t ORDER BY a",
    "a FROM t WHERE a > 0",
  ])("rejects unsafe use of pending totals: %s", async (expr) => {
    await expect(
      select(`WITH t AS (SELECT SUM(amount) AS a FROM "main.precise") SELECT ${expr}`),
    ).rejects.toThrow(FdlError);
  });
});

it("streams parallel sums with different scales through several CTE projections", async () => {
  const rows =
    await select(`WITH __fdl_totals AS (SELECT amount, wide, id FROM "main.precise" WHERE id IN (1,2,3)),
 s AS (SELECT SUM(amount) AS revenue, SUM(wide) AS balance FROM __fdl_totals),
 p AS (SELECT revenue AS a, balance AS b FROM s)
 SELECT a, b FROM p`);
  expect(rows).toEqual([
    { a: "2469135780246912.04", b: "2469135780246913578024691356.0000000004" },
  ]);
});

it("streams a composite key with qualified columns and a projected alias", async () => {
  const rows =
    await select(`WITH s AS (SELECT id AS yr, id AS company, amount FROM "main.precise" WHERE id IN (1,2,3))
 SELECT h.company AS c, h.yr, SUM(h.amount) AS n FROM s h GROUP BY h.company,h.yr ORDER BY c`);
  expect(rows).toEqual([
    { c: 1n, yr: 1n, n: "1234567890123456.01" },
    { c: 3n, yr: 3n, n: "1234567890123456.03" },
  ]);
});

it.each([
  'WITH a AS (SELECT id, SUM(amount) AS n FROM "main.precise" GROUP BY id) SELECT SUM(n) AS total FROM a',
  'SELECT SUM(amount) AS total FROM "main.precise" GROUP BY id, stamp',
  'SELECT SUM(amount) AS total FROM "main.precise" GROUP BY id + 1',
  'SELECT SUM(DISTINCT amount) AS total FROM "main.precise"',
  'SELECT id, SUM(amount) AS total FROM "main.precise"',
  'SELECT SUM(amount) AS total FROM "main.precise" ORDER BY total',
])("rejects unsafe aggregate plans before scanning: %s", async (sql) => {
  const keys = serve(undefined, "precise");
  const db = await connect(root, { token: "test" });
  await expect(db.query(sql)).rejects.toThrow(FdlError);
  expect(keys.some((key) => /\.(avro|parquet)$/.test(key))).toBe(false);
});
