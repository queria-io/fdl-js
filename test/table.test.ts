import { describe, expect, it } from "vitest";
import { fileStore } from "../src/node.js";
import { FdlError, open } from "../src/repo.js";
import { readTable, rowCount } from "../src/table.js";
import { type Condition, memoryFooterCache } from "../src/parquet.js";
import { tableNames, tableFiles } from "../src/repo.js";
import { readTableColumns } from "../src/table.js";
import type { Store } from "../src/store.js";

const store = fileStore(new URL("./fixture/rest-repo/", import.meta.url).pathname);

describe("rowCount", () => {
  it("counts rows without the deleted ones, from the manifest", async () => {
    const version = await open(store);
    expect(await rowCount(version, "geo.town")).toBe(10000);
    expect(await rowCount(version, "main.gone")).toBe(5);
    expect(await rowCount(version, "main.renamed")).toBe(13);
    expect(await rowCount(version, "main.empty")).toBe(0);
    expect(await rowCount(version, "main.nope")).toBeUndefined();
  });
});

describe("readTable", () => {
  it("reads every file of a table, without deleted rows", async () => {
    const rows = await readTable(store, await open(store), "main.renamed");
    expect(rows.map((r) => Number(r.b))).toEqual([0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]);
    expect(rows.map((r) => r.c)).toEqual([...Array.from({ length: 12 }, () => null), "x"]);
  });

  it("reads each version's own rows", async () => {
    const gone = async (rev: string) =>
      (await readTable(store, await open(store, rev), "main.gone")).map((r) => Number(r.i));
    expect(await gone("1.0.0")).toHaveLength(10);
    expect(await gone("2.0.0")).toEqual([3, 4, 5, 6, 7, 8, 9]);
    expect(await gone("2.0.1")).toEqual([5, 6, 7, 8, 9]);
  });

  it("reads the rows and columns asked for", async () => {
    const version = await open(store);
    expect(
      await readTable(store, version, "geo.town", {
        where: ["n", { in: [1, 9999] }],
        columns: ["n", "name"],
      }),
    ).toEqual([
      { n: 1n, name: "town 1" },
      { n: 9999n, name: "town 9999" },
    ]);
    expect(await readTable(store, version, "main.renamed", { columns: ["b"] })).toHaveLength(13);
    expect(await readTable(store, version, "main.empty")).toEqual([]);
  });

  it("leaves out a column the table lacks, and refuses when it lacks them all", async () => {
    const version = await open(store);
    const read = (columns: string[], where?: ["n", number]) =>
      readTable(store, version, "geo.town", { columns, ...(where ? { where } : {}) });
    expect(await read(["name", "added_later"], ["n", 1])).toEqual([{ n: 1n, name: "town 1" }]);
    await expect(read(["nmae"])).rejects.toThrow("no column nmae in geo.town");
    await expect(read(["nmae", "added_later"], ["n", 1])).rejects.toThrow(FdlError);
  });

  it("refuses a table the version lacks", async () => {
    await expect(readTable(store, await open(store), "main.nope")).rejects.toThrow(FdlError);
  });
});

describe("Iceberg scan pruning", () => {
  const conditions: [string, string, Condition][] = [
    ...[0, 9, 10, 11, 12, 13, -1].flatMap((n): [string, string, Condition][] => [
      ["main.renamed", "b", n],
      ["main.renamed", "b", BigInt(n)],
      ["main.renamed", "b", { gt: n }],
      ["main.renamed", "b", { gte: n }],
      ["main.renamed", "b", { lt: n }],
      ["main.renamed", "b", { lte: n }],
      ["main.renamed", "b", { in: [n, n + 3] }],
    ]),
    ["main.renamed", "b", { gte: 9, lt: 12 }],
    ["main.renamed", "c", "x"],
    ["main.renamed", "c", "y"],
    ["main.renamed", "c", { prefix: "x" }],
    ["main.widened", "u", 4294967295],
    ["main.widened", "u", { lt: 4 }],
    ["main.widened", "a", { in: [1, 2] }],
    ["main.nested", "id", 2],
    ["main.gone", "i", { lte: 4 }],
    ["geo.town", "name", { prefix: "town 99" }],
    ["geo.town", "local_government_code", "000009"],
  ];
  it("agrees with file reads across renames, bounds, deletes and type promotions", async () => {
    const version = await open(store);
    const cache = memoryFooterCache();
    for (const [table, column, condition] of conditions) {
      const where = [column, condition] as const;
      expect(
        await readTable(store, version, table, { where }),
        table + " " + column + " " + String(condition),
      ).toEqual(await readTable(store, version, table, { where, cache }));
    }
  });
  it("opens only the matching data file", async () => {
    const opened = new Set<string>();
    const counting: Store = {
      ...store,
      range: (key, start, len) => {
        opened.add(key);
        return store.range(key, start, len);
      },
    };
    const version = await open(counting);
    const files = await tableFiles(version, "main.renamed");
    opened.clear();
    expect(await readTable(counting, version, "main.renamed", { where: ["b", 11] })).toHaveLength(
      1,
    );
    expect(files!.map((f) => opened.has(f.key))).toEqual([false, true, false]);
  });
  it("slices live rows before filtering across files and deletions", async () => {
    const version = await open(store);
    for (const [table, name, start, end] of [
      ["main.gone", "i", 1, 4],
      ["main.renamed", "b", 8, 13],
    ] as const) {
      const all = await readTable(store, version, table);
      const options = { rowStart: start, rowEnd: end, where: [name, { gte: 7 }] as const };
      const expected = all.slice(start, end).filter((r) => Number(r[name]) >= 7);
      expect(await readTable(store, version, table, options)).toEqual(expected);
      expect(
        await readTable(store, version, table, { ...options, cache: memoryFooterCache() }),
      ).toEqual(expected);
      expect([
        ...(await readTableColumns(store, version, table, options)).columns[name]!.values,
      ]).toEqual(expected.map((r) => r[name]));
    }
  });
});

it("preserves the file reader's values and types", async () => {
  for (const rev of ["1.0.0", "2.0.0", "2.0.1"]) {
    const version = await open(store, rev);
    for (const table of await tableNames(version)) {
      const reference = await readTable(store, version, table, { cache: memoryFooterCache() });
      expect(await readTable(store, version, table), table).toEqual(reference);
    }
  }
});
