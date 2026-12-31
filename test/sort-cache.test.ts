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
      { "schema-id": 0, type: "struct", fields: [{ id: 0, name: "k", type, required: false }] },
    ],
  };
  const reads: number[] = [];
  const source: PreparableDataSource = {
    schema: { fields },
    numRows: keys.length,
    prepareScan({ columns }) {
      return {
        schema: { fields: columns.map((d) => fields[d.field]) },
        residual: {},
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
    "SELECT * FROM t WHERE k=2 ORDER BY k LIMIT 1",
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
