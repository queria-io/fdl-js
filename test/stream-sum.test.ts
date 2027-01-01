import {
  asyncRow,
  collect,
  parseSql,
  executeSql,
  type Statement,
  type ExecuteSqlOptions,
  type ScannableDataSource,
} from "squirreling";
import { expect, it } from "vitest";
import { decimalSumPlan } from "../src/decimal-sum.js";
import { fixed } from "../src/decimal.js";

function streamSum(
  statement: Statement,
  tables: ExecuteSqlOptions["tables"],
  signal?: AbortSignal,
) {
  const plan = decimalSumPlan(statement, new Set(["x", "yr", "a", "b"]), (name) =>
    name === "x" ? { scale: 4 } : undefined,
  );
  return executeSql({
    tables: { ...tables, [plan.relation]: plan.source(tables, signal) },
    query: plan.rewritten,
    signal,
  });
}

it("folds signed unscaled DECIMAL(38,4) with cancellation, repeated groups and nulls", async () => {
  const statement = parseSql({
    query:
      "WITH a AS (SELECT yr, x AS f FROM t), b AS (SELECT yr, SUM(f) AS n FROM a GROUP BY yr) SELECT yr,n FROM b ORDER BY yr",
  });
  const large = 99999999999999999999999999999999999998n;
  const t = [
    { yr: 1, x: large },
    { yr: 2, x: null },
    { yr: 3, x: 90071992547409931234n },
    { yr: 1, x: 1n },
    { yr: 1, x: -large },
    { yr: 3, x: null },
  ];
  const result = streamSum(statement, { t });
  const rows = await collect(result);
  expect(rows.map(({ yr, n }) => [yr, typeof n === "bigint" ? fixed(n, 4) : n])).toEqual([
    [1, "0.0001"],
    [2, null],
    [3, "9007199254740993.1234"],
  ]);
});

it("reads each input cell before requesting the next row", async () => {
  let consumed = 0;
  const t: ScannableDataSource = {
    columns: ["x"],
    scan: () => ({
      appliedWhere: false,
      appliedLimitOffset: false,
      async *rows() {
        for (let i = 0; i < 100; i++) {
          const row = asyncRow({ x: 1n }, ["x"]);
          yield {
            ...row,
            resolved: undefined,
            cells: {
              x: async () => {
                consumed++;
                return 1n;
              },
            },
          };
          expect(consumed).toBe(i + 1);
        }
      },
    }),
  };
  const result = streamSum(parseSql({ query: "SELECT SUM(x) AS total FROM t" }), { t });
  expect(await collect(result)).toEqual([{ total: 100n }]);
});

it("separates typed tuple keys and repeated NULLs even when the text contains delimiters", async () => {
  const t = [
    { a: "a|b", b: "c", x: 1n },
    { a: "a", b: "b|c", x: 2n },
    { a: "a|b", b: "c", x: 3n },
    { a: null, b: "", x: null },
    { a: "null", b: "", x: 4n },
    { a: null, b: "", x: 5n },
    { a: 1, b: "x", x: 6n },
    { a: "1", b: "x", x: 7n },
    { a: 1n, b: "x", x: 8n },
    { a: "", b: null, x: null },
  ];
  const result = streamSum(parseSql({ query: "SELECT a, b, SUM(x) AS n FROM t GROUP BY a,b" }), {
    t,
  });
  expect(await collect(result)).toEqual([
    { a: "a|b", b: "c", n: 4n },
    { a: "a", b: "b|c", n: 2n },
    { a: null, b: "", n: 5n },
    { a: "null", b: "", n: 4n },
    { a: 1, b: "x", n: 6n },
    { a: "1", b: "x", n: 7n },
    { a: 1n, b: "x", n: 8n },
    { a: "", b: null, n: null },
  ]);
});

it("groups on hidden keys and applies ORDER BY and LIMIT after summing", async () => {
  const t = [
    { a: 1, b: 2, x: 7n },
    { a: 1, b: 3, x: 2n },
    { a: 1, b: 2, x: 8n },
    { a: 2, b: 9, x: 11n },
  ];
  const query = "SELECT a AS k, SUM(x) AS n FROM t GROUP BY a,b ORDER BY k DESC LIMIT 2";
  expect(await collect(streamSum(parseSql({ query }), { t }))).toEqual([
    { k: 2, n: 11n },
    { k: 1, n: 15n },
  ]);
});
it("does not invent a group for empty input", async () => {
  const query = "SELECT SUM(x) AS n FROM t WHERE a=0 GROUP BY a,b";
  expect(await collect(streamSum(parseSql({ query }), { t: [{ a: 1, b: 2, x: 7n }] }))).toEqual([]);
});
it("closes the source when the scan is cancelled", async () => {
  const controller = new AbortController();
  let closed = false;
  const t: ScannableDataSource = {
    columns: ["x"],
    scan: () => ({
      appliedWhere: false,
      appliedLimitOffset: false,
      async *rows() {
        try {
          yield asyncRow({ x: 1n }, ["x"]);
          controller.abort(new Error("cancelled"));
          yield asyncRow({ x: 2n }, ["x"]);
        } finally {
          closed = true;
        }
      },
    }),
  };
  await expect(
    collect(streamSum(parseSql({ query: "SELECT SUM(x) AS n FROM t" }), { t }, controller.signal)),
  ).rejects.toThrow("cancelled");
  expect(closed).toBe(true);
});
