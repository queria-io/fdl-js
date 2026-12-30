import { describe, expect, it } from "vitest";
import { fileStore } from "../src/node.js";
import { FdlError, open } from "../src/repo.js";
import { readTable, rowCount } from "../src/table.js";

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
