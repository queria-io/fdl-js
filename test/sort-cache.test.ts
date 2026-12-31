import {
  collect,
  executeSql,
  parseSql,
  type PreparableDataSource,
  type SqlPrimitive,
} from "squirreling";
import { expect, it } from "vitest";
import { rankedPage, sortCache } from "../src/sort-cache.js";
import type { Metadata } from "../src/catalog.js";

type Kind = "long" | "int" | "string";
function fixture(keys: SqlPrimitive[], type: Kind) {
  const fields = ["k", "id"].map((name, id) => ({
    id,
    name,
    nullable: true,
    dataType: { type: "unknown" as const },
  }));
  const metadata: Pick<Metadata, "schemas" | "current-schema-id"> = {
    "current-schema-id": 0,
    schemas: [
      {
        "schema-id": 0,
        type: "struct",
        fields: [
          { id: 0, name: "k", type, required: false },
          { id: 1, name: "id", type: "int", required: false },
        ],
      },
    ],
  };
  const reads: number[] = [];
  const source: PreparableDataSource = {
    schema: { fields },
    numRows: keys.length,
    prepareScan({ columns, filter }) {
      return {
        schema: { fields: columns.map((d) => fields[d.field]) },
        residual: { filter },
        properties: {},
        async *batches() {
          for (let start = 0; start < keys.length; start += 3) {
            const values = keys.slice(start, start + 3);
            const length = values.length;
            yield {
              selection: { type: "all", length },
              columns: columns.map(({ field }) => ({
                read({ selection }) {
                  reads.push(field);
                  const rows =
                    selection.type === "indices"
                      ? Array.from(selection.indices)
                      : values.map((_, i) => i);
                  return {
                    type: "values",
                    length: rows.length,
                    values: rows.map((i) => (field ? start + i : values[i])),
                  };
                },
              })),
            };
          }
        },
      };
    },
  };
  return { metadata, source, reads };
}

it.each<[Kind, SqlPrimitive[]]>([
  ["int", [2, null, 2, 0, null, 0, 2]],
  ["string", ["a", "b", "a", null, "あ", "", null]],
  ["long", [9007199254740993n, null, 9007199254740992n, 1n, 1n, null, -2n]],
])("reuses %s ranks across pages, null placement and direction", async (type, keys) => {
  const { source, metadata, reads } = fixture(keys, type);
  const cache = sortCache(1024);
  for (const direction of ["ASC", "DESC"])
    for (const nulls of ["NULLS FIRST", "NULLS LAST", ""]) {
      const ids: number[] = [];
      for (const offset of [0, 2, 4, 6, 8]) {
        const statement = parseSql({
          query: `SELECT k,id FROM t ORDER BY k ${direction} ${nulls} LIMIT 2 OFFSET ${offset}`,
        });
        const page = await rankedPage(cache, statement, "t", metadata, source);
        if (!page) throw Error("not cached");
        const result = await collect(executeSql({ tables: { t: page.source }, query: page.query }));
        for (const row of result) {
          ids.push(Number(row.id));
          expect(row.k).toBe(keys[Number(row.id)]);
        }
      }
      const reference = fixture(keys, type);
      const expected = await collect(
        executeSql({
          tables: { t: reference.source },
          query: `SELECT k,id FROM t ORDER BY k ${direction} ${nulls} LIMIT 7`,
        }),
      );
      expect(ids).toEqual(expected.map((row) => row.id));
    }
  expect(reads.filter((f) => f === 0)).toHaveLength(3);
});
it("skips over-budget, disabled and unsupported scans and never commits a cancelled build", async () => {
  const { source, metadata, reads } = fixture([1, 2, 3], "int");
  const statement = parseSql({ query: "SELECT * FROM t ORDER BY k LIMIT 1" });
  for (const bytes of [0, 1])
    expect(await rankedPage(sortCache(bytes), statement, "t", metadata, source)).toBeUndefined();
  const cache = sortCache(1024);
  for (const query of [
    "SELECT * FROM t WHERE k=2 OR k=3 ORDER BY k LIMIT 1",
    "SELECT * FROM t ORDER BY k,id LIMIT 1",
    "SELECT * FROM t ORDER BY k",
    "SELECT DISTINCT k FROM t ORDER BY k LIMIT 1",
  ]) {
    expect(await rankedPage(cache, parseSql({ query }), "t", metadata, source)).toBeUndefined();
  }
  expect(reads).toEqual([]);
  const controller = new AbortController();
  const pending = rankedPage(cache, statement, "t", metadata, source, controller.signal);
  controller.abort();
  await expect(pending).rejects.toMatchObject({ name: "AbortError" });
  expect(cache.index).toBeUndefined();
  expect(() => sortCache(-1)).toThrow("sortCacheBytes");
});

it("reuses matching ordinals across pages and directions and isolates different predicates", async () => {
  const { source, metadata, reads } = fixture([2, 0, 1, null, 2, 1, 2], "int");
  const cache = sortCache(1024);
  async function run(where: string, direction = "ASC", offset = 0) {
    const query = `SELECT k FROM t ${where} ORDER BY k ${direction} NULLS LAST LIMIT 2 OFFSET ${offset}`;
    const page = await rankedPage(cache, parseSql({ query }), "t", metadata, source);
    if (!page) throw Error("not cached");
    return (await collect(executeSql({ tables: { t: page.source }, query: page.query }))).map(
      (r) => r.k,
    );
  }
  expect(await run("WHERE id >= 3")).toEqual([1, 2]);
  const first = cache.index;
  expect(reads).toEqual([1, 1, 0, 1, 0]);
  expect(await run("WHERE id>=3", "ASC", 2)).toEqual([2, null]);
  expect(await run("WHERE id >= 3", "DESC")).toEqual([2, 2]);
  expect(cache.index).toBe(first);
  expect(reads).toHaveLength(5);
  expect(await run("WHERE id >= 7")).toEqual([]);
  expect(await run("WHERE id < 3")).toEqual([0, 1]);
  expect(await run("WHERE k < 3")).toEqual([0, 1]);
  expect(await run("WHERE k = 2")).toEqual([2, 2]);
  expect(await run("")).toEqual([0, 1]);
});

it.each<[Kind, SqlPrimitive[], string]>([
  ["long", [9007199254740994n, null, 9007199254740993n, 0n], "9007199254740993n"],
  ["string", ["13", "130", null, "13", "01"], "'13'"],
  ["int", [-1, null, 0, 1, 2], "0"],
])("matches SQL for %s comparisons on the key", async (kind, keys, literal) => {
  const cache = sortCache(1024);
  const { source, metadata } = fixture(keys, kind);
  for (const op of ["=", "<>", "<", "<=", ">", ">="]) {
    const query = `SELECT id,k FROM t WHERE k ${op} ${literal} ORDER BY k DESC LIMIT 10`;
    const page = await rankedPage(cache, parseSql({ query }), "t", metadata, source);
    if (!page) throw Error("not cached");
    expect(await collect(executeSql({ tables: { t: page.source }, query: page.query }))).toEqual(
      await collect(executeSql({ tables: { t: source }, query })),
    );
  }
});

it("replays the same pruned candidate positions across projections without rereading keys", async () => {
  const { source, metadata, reads } = fixture([0, 1, 2, 7, 1, null, 0, 1, 0, 3, 1, 6], "int");
  const raw = source.prepareScan;
  const pruned: PreparableDataSource = {
    ...source,
    prepareScan(request) {
      // Simulate skipping groups before and between matches, leaving false positives.
      expect(request.filter).toMatchObject({ type: "binary", op: ">=" });
      expect(request.columns.map((d) => [d.field, d.mode])).toEqual([
        [0, "deferred"],
        [1, "deferred"],
      ]);
      const scan = raw(request);
      return {
        ...scan,
        async *batches(options) {
          let group = 0;
          for await (const batch of scan.batches(options)) {
            if (group++ % 2 === 1) yield batch;
          }
        },
      };
    },
  };
  const cache = sortCache(1024);
  async function run(projection: string, order: string, offset: number) {
    const query = `SELECT ${projection} FROM t WHERE k >= 3 ORDER BY k ${order} LIMIT 2 OFFSET ${offset}`;
    const page = await rankedPage(cache, parseSql({ query }), "t", metadata, pruned);
    if (!page) throw Error("not cached");
    return collect(executeSql({ tables: { t: page.source }, query: page.query }));
  }
  expect(await run("id", "ASC", 0)).toEqual([{ id: 9 }, { id: 11 }]);
  expect(await run("k,id", "ASC", 2)).toEqual([{ k: 7, id: 3 }]);
  expect(await run("id", "DESC", 0)).toEqual([{ id: 3 }, { id: 11 }]);
  expect(reads.filter((field) => field === 0)).toHaveLength(2);
});

it.each<[Kind, SqlPrimitive[]]>([
  ["int", [2, null, 5, 2, -1, null, 0, 5, 3, 2]],
  ["long", [9007199254740993n, null, 5n, 2n, -1n, null, 0n, 5n, 3n, 2n]],
  ["string", ["b", null, "e", "b", "", null, "a", "e", "c", "b"]],
])(
  "grows %s keys and ranks with the pruned batches instead of the full table",
  async (kind, keys) => {
    const { source, metadata } = fixture(keys, kind);
    // The table has many more rows than the batches returned after pruning.
    const pruned = { ...source, numRows: 1_000_000 };
    const cache = sortCache(64 * 1024 * 1024);
    for (const direction of ["ASC", "DESC"]) {
      const query = `SELECT k,id FROM t WHERE id >= 1 ORDER BY k ${direction} NULLS LAST LIMIT 10`;
      const page = await rankedPage(cache, parseSql({ query }), "t", metadata, pruned);
      if (!page || !cache.index) throw Error("not cached");
      expect(cache.index.ascending.buffer.byteLength).toBeLessThanOrEqual(
        2 * keys.length * Uint32Array.BYTES_PER_ELEMENT,
      );
      expect(await collect(executeSql({ tables: { t: page.source }, query: page.query }))).toEqual(
        await collect(executeSql({ tables: { t: source }, query })),
      );
    }
  },
);
