import { executeSql, type QueryResults } from "squirreling";
import { expect, it } from "vitest";
import { wrapResult } from "../src/result.js";

function native(signal?: AbortSignal): QueryResults {
  return {
    columns: ["n", "label"],
    signal,
    rows() {
      throw new Error("unexpected row materialization");
    },
    async *batches() {
      for (const i of [1, 3]) {
        yield {
          selection: { type: "all", length: 2 },
          columns: [
            {
              type: "typed",
              values: Int32Array.of(-1, i, i + 1).subarray(1),
              length: 2,
              ...(i === 3 ? { validity: Uint8Array.of(0, 1) } : {}),
            },
            { type: "constant", value: "item", length: 2 },
          ],
        };
      }
    },
  };
}

it("copies native batches and validity masks without constructing rows", async () => {
  const result = wrapResult(native());
  expect(result.columns).toEqual(["n", "label"]);
  expect(await result.toColumns()).toEqual({
    rows: 4,
    columns: {
      n: { values: Int32Array.of(1, 2, 3, 4), valid: Uint8Array.of(1, 1, 0, 1) },
      label: { values: ["item", "item", "item", "item"] },
    },
  });
  await expect(result.toArray()).rejects.toThrow("already consumed");
});

it("keeps selected values and nulls, including integers wider than int64", async () => {
  const source = native();
  source.columns = ["id", "price"];
  source.batches = async function* () {
    yield {
      selection: { type: "indices", length: 3, indices: Uint32Array.of(0, 2) },
      columns: [
        { type: "values", length: 3, values: [1n, 2n, 2n ** 80n] },
        {
          type: "typed",
          length: 3,
          values: Float64Array.of(0, 100, 3),
          validity: Uint8Array.of(0, 1, 1),
        },
      ],
    };
  };
  expect(await wrapResult(source).toColumns()).toEqual({
    rows: 2,
    columns: {
      id: { values: [1n, 2n ** 80n] },
      price: { values: Float64Array.of(0, 3), valid: Uint8Array.of(0, 1) },
    },
  });
});

it("streams one batch at a time and respects cancellation", async () => {
  const controller = new AbortController();
  const result = wrapResult(native(controller.signal));
  const batches = result.batches()[Symbol.asyncIterator]();
  expect((await batches.next()).value.rows).toEqual(2);
  controller.abort(new Error("cancelled"));
  await expect(batches.next()).rejects.toThrow("cancelled");
  await expect(result.toColumns()).rejects.toThrow("already consumed");
});

const run = (query: string) =>
  wrapResult(executeSql({ query, tables: { t: [{ n: 1 }, { n: 2 }] } }));
it("supports aggregate plans without batches and returns named empty columns", async () => {
  const sql = "SELECT SUM(n) AS total FROM t";
  expect(await run(sql).toArray()).toEqual([{ total: 3 }]);
  expect(await run(sql).toColumns()).toEqual({
    rows: 1,
    columns: { total: { values: Float64Array.of(3) } },
  });
  expect(await run("SELECT n FROM t WHERE n > 10").toColumns()).toEqual({
    rows: 0,
    columns: { n: { values: [] } },
  });
});
it("rejects ambiguous output names", () => {
  expect(() => run("SELECT n AS x, n AS x FROM t")).toThrow("unique");
});
