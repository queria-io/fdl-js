import { describe, expect, it } from "vitest";
import { fileStore } from "../src/node.js";
import { type Filter, openParquet, readFilter } from "../src/parquet.js";
import { open, tableFiles } from "../src/repo.js";
import { readTable } from "../src/table.js";

const store = fileStore(new URL("./fixture/repo/", import.meta.url).pathname);
const fixture = fileStore(new URL("./fixture/", import.meta.url).pathname);

const town = async (reads?: number[]) =>
  openParquet(store, tableFiles(await open(store), "geo.town")![0]!, {
    onRead: (b) => reads?.push(b),
  });

const kinds = async (reads?: number[]) => {
  const key = "kinds.parquet";
  const bytes = (await fixture.size(key))!;
  return openParquet(fixture, { key, rows: 10_240, bytes }, { onRead: (b) => reads?.push(b) });
};

const sum = (xs: number[]) => xs.reduce((a, b) => a + b, 0);
type Town = { lg_code: string; n: bigint; name: string };
const ns = (rows: { n: bigint }[]) => rows.map((r) => Number(r.n));

describe("readFilter", () => {
  it("ANDs the conditions of several columns", async () => {
    const rows = await readFilter<Town>(await town(), {
      lg_code: "000003",
      n: { $gte: 3500 },
    });
    expect(ns(rows)).toEqual(Array.from({ length: 500 }, (_, i) => 3500 + i));
  });

  it("reads only the row groups that can match", async () => {
    const some: number[] = [];
    const all: number[] = [];
    await readFilter(await town(some), { n: { $gte: 9000 }, name: { $prefix: "town 9" } });
    await readFilter(await town(all), { n: { $ne: -1 } });
    expect(sum(some)).toBeLessThan(sum(all) / 2);
  });

  it("ORs and NORs filters", async () => {
    const parquet = await town();
    const or = await readFilter<Town>(parquet, {
      $or: [{ lg_code: "000001" }, { n: { $lt: 3 } }],
    });
    expect(ns(or)).toEqual([0, 1, 2, ...Array.from({ length: 1000 }, (_, i) => 1000 + i)]);
    const nor = await readFilter<Town>(parquet, {
      $nor: [{ n: { $lt: 9998 } }, { n: 9999 }],
    });
    expect(ns(nor)).toEqual([9998]);
  });

  it("takes $in, $nin, $ne, $not and bounds together", async () => {
    const parquet = await town();
    const rows = await readFilter<Town>(parquet, {
      lg_code: { $in: ["000002", "000004"] },
      n: { $gte: 2000, $lt: 4005, $nin: [2000n, 2001], $not: { $gt: 4002, $lte: 4003 } },
      name: { $ne: "town 2002" },
    });
    expect(ns(rows).slice(0, 3)).toEqual([2003, 2004, 2005]);
    expect(ns(rows).slice(-4)).toEqual([4000, 4001, 4002, 4004]);
    expect(rows).toHaveLength(997 + 4);
  });

  it("returns the columns given, and reads the filter's columns to test rows", async () => {
    const rows = await readFilter(await town(), { n: 7 }, ["name"]);
    expect(rows).toEqual([{ name: "town 7" }]);
  });

  it("leaves out row groups by their bloom filters for top-level equalities", async () => {
    const bloom: number[] = [];
    const none: number[] = [];
    const rows = await readFilter<{ n: bigint; kind: string }>(await kinds(bloom), {
      $and: [{ kind: "c" }, { n: { $gte: 0 } }],
    });
    await readFilter(await kinds(none), { kind: { $prefix: "c" } });
    expect(rows.length).toBeGreaterThan(0);
    expect(rows.every((r) => r.kind === "c")).toBe(true);
    expect(sum(bloom)).toBeLessThan(sum(none));
  });

  it("compares strings in code point order, as readWhere does", async () => {
    const rows = await readFilter<{ addr: string }>(await kinds(), {
      addr: { $gte: "東京都", $lt: "神" },
    });
    expect(rows).toHaveLength(4096);
    expect(rows.every((r) => r.addr.startsWith("東京都"))).toBe(true);
  });

  it("refuses unknown operators and columns the table lacks", async () => {
    const parquet = await town();
    await expect(readFilter(parquet, { n: { $like: "x" } } as unknown as Filter)).rejects.toThrow(
      "unknown operator",
    );
    await expect(readFilter(parquet, { $and: [], n: 1 } as unknown as Filter)).rejects.toThrow();
    await expect(readFilter(parquet, { nope: 1 })).rejects.toThrow("no column nope");
  });
});

describe("readTable with a filter", () => {
  it("matches null only with an equality with null", async () => {
    const version = await open(store);
    const read = async (filter: Filter) =>
      (await readTable<{ b: bigint }>(store, version, "main.renamed", { filter })).map((r) =>
        Number(r.b),
      );
    expect(await read({ c: null })).toEqual([0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]);
    expect(await read({ c: { $ne: null } })).toEqual([12]);
    expect(await read({ c: { $ne: "y" } })).toEqual([12]);
    expect(await read({ c: { $in: ["x", null] }, b: { $gt: 10 } })).toEqual([11, 12]);
  });

  it("finds renamed columns and fills those added later", async () => {
    const version = await open(store);
    const day = new Date("2020-01-02T00:00:00Z");
    const rows = await readTable(store, version, "main.nested", {
      filter: { d: day, id: { $lte: 2 } },
      columns: ["id"],
    });
    expect(rows).toEqual([{ id: 1 }, { id: 2 }]);
    expect(await readTable(store, version, "main.nested", { filter: { d: { $lt: day } } })).toEqual(
      [],
    );
    const renamed = await readTable(store, version, "main.renamed", { filter: { b: 3 } });
    expect(renamed).toEqual([{ b: 3n, c: null }]);
  });

  it("counts offset and limit in matching rows, and stops reading files at the limit", async () => {
    const version = await open(store);
    const keys = new Set<string>();
    const watched = {
      ...store,
      range: (key: string, offset: number, length: number) => (
        keys.add(key),
        store.range(key, offset, length)
      ),
    };
    const rows = await readTable<{ b: bigint }>(watched, version, "main.renamed", {
      filter: { b: { $gte: 2 } },
      offset: 1,
      limit: 2,
    });
    expect(rows.map((r) => Number(r.b))).toEqual([3, 4]);
    expect(keys.size).toBe(1);
    const all = await readTable<{ b: bigint }>(store, version, "main.renamed", {
      filter: { b: { $gte: 2 } },
      offset: 9,
    });
    expect(all.map((r) => Number(r.b))).toEqual([11, 12]);
  });
});
