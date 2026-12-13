import { describe, expect, it } from "vitest";
import { fileStore } from "../src/node.js";
import { FdlError, open } from "../src/repo.js";
import { readTable, rowCount } from "../src/table.js";

const store = fileStore(new URL("./fixture/repo/", import.meta.url).pathname);

describe("rowCount", () => {
  it("counts rows without the deleted ones, from tables.json", async () => {
    const version = await open(store);
    expect(rowCount(version, "geo.town")).toBe(10000);
    expect(rowCount(version, "main.gone")).toBe(7);
    expect(rowCount(version, "main.renamed")).toBe(13);
    expect(rowCount(version, "main.empty")).toBe(0);
    expect(rowCount(version, "main.nope")).toBeUndefined();
  });
});

describe("readTable", () => {
  it("reads every file of a table in order, without deleted rows", async () => {
    const rows = await readTable<{ b: bigint; c: string | null }>(
      store,
      await open(store),
      "main.renamed",
    );
    expect(rows.map((r) => Number(r.b))).toEqual([0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]);
    expect(rows.at(-1)!.c).toBe("x");
    expect(rows.slice(0, -1).every((r) => r.c === null)).toBe(true);
  });

  it("leaves out deleted rows", async () => {
    const rows = await readTable<{ i: bigint }>(store, await open(store), "main.gone");
    expect(rows.map((r) => Number(r.i))).toEqual([3, 4, 5, 6, 7, 8, 9]);
  });

  it("takes offset and limit across files and deleted rows", async () => {
    const version = await open(store);
    const read = async (offset: number, limit?: number) =>
      (
        await readTable<{ b: bigint }>(store, version, "main.renamed", {
          offset,
          ...(limit !== undefined ? { limit } : {}),
          columns: ["b"],
        })
      ).map((r) => Number(r.b));
    expect(await read(8, 4)).toEqual([8, 9, 10, 11]);
    expect(await read(11)).toEqual([11, 12]);
    expect(await read(13)).toEqual([]);
    expect(await read(0, 0)).toEqual([]);
    const gone = await readTable<{ i: bigint }>(store, version, "main.gone", {
      offset: 2,
      limit: 3,
    });
    expect(gone.map((r) => Number(r.i))).toEqual([5, 6, 7]);
  });

  it("opens only the files the rows asked for are in", async () => {
    const version = await open(store);
    const keys = new Set<string>();
    const watched = {
      ...store,
      range: (key: string, offset: number, length: number) => (
        keys.add(key),
        store.range(key, offset, length)
      ),
    };
    await readTable(watched, version, "main.renamed", { offset: 13 - 1 });
    expect(keys.size).toBe(1);
  });

  it("reads only the row groups the range reaches", async () => {
    const version = await open(store);
    const reads: number[] = [];
    const all: number[] = [];
    await readTable(store, version, "geo.town", { limit: 10, onRead: (b) => reads.push(b) });
    await readTable(store, version, "geo.town", { onRead: (b) => all.push(b) });
    const sum = (xs: number[]) => xs.reduce((a, b) => a + b, 0);
    expect(sum(reads)).toBeLessThan(sum(all) / 2);
    const rows = await readTable<{ n: bigint }>(store, version, "geo.town", {
      offset: 4095,
      limit: 3,
      columns: ["n"],
    });
    expect(rows.map((r) => Number(r.n))).toEqual([4095, 4096, 4097]);
  });

  it("reads columns as they are now", async () => {
    const rows = await readTable(store, await open(store), "main.nested", { columns: ["id", "d"] });
    expect(rows).toHaveLength(2);
    expect(rows[0]).toEqual({ id: 1, d: new Date("2020-01-02T00:00:00Z") });
  });

  it("refuses a table the version lacks and a bad offset", async () => {
    const version = await open(store);
    await expect(readTable(store, version, "main.nope")).rejects.toThrow(FdlError);
    await expect(readTable(store, version, "geo.town", { offset: -1 })).rejects.toThrow(FdlError);
    await expect(readTable(store, version, "geo.town", { limit: 1.5 })).rejects.toThrow(FdlError);
  });
});
