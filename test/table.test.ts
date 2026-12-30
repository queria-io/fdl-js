import { describe, expect, it } from "vitest";
import { fileStore } from "../src/node.js";
import { type Condition, filesFor } from "../src/parquet.js";
import { type DataFile, FdlError, open, tableFiles, type Version } from "../src/repo.js";
import type { Store } from "../src/store.js";
import { readTable, rowCount } from "../src/table.js";

const store = fileStore(new URL("./fixture/repo/", import.meta.url).pathname);

describe("rowCount", () => {
  it("counts rows without the deleted ones, from the manifest", async () => {
    const version = await open(store);
    expect(rowCount(version, "geo.town")).toBe(10000);
    expect(rowCount(version, "main.gone")).toBe(5);
    expect(rowCount(version, "main.renamed")).toBe(13);
    expect(rowCount(version, "main.empty")).toBe(0);
    expect(rowCount(version, "main.nope")).toBeUndefined();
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

describe("filesFor", () => {
  const file = (type: string, lower?: string, upper?: string): DataFile => ({
    key: "f",
    rows: 1,
    bytes: 1,
    columns: [{ id: 7, name: "c", type }],
    ...(lower === undefined ? {} : { lower: { "7": lower } }),
    ...(upper === undefined ? {} : { upper: { "7": upper } }),
  });
  const kept = (f: DataFile, condition: Condition) => filesFor([f], "c", condition).length === 1;
  const day = (text: string) => new Date(text);

  it.each<[string, DataFile, Condition, boolean]>([
    ["a string inside", file("string", "b", "d"), "c", true],
    ["a string outside", file("string", "b", "d"), "e", false],
    ["a string past U+FFFF", file("string", "\u{ff5e}", "\u{ff5e}"), "\u{1f600}", false],
    ["a prefix of the bounds", file("string", "town 1", "town 9"), { prefix: "town" }, true],
    ["a prefix outside", file("string", "town 1", "town 9"), { prefix: "village" }, false],
    ["a long, by number", file("long", "10", "20"), 15, true],
    ["a long, by bigint", file("long", "10", "20"), 21n, false],
    [
      "a long past 2^53",
      file("long", "9007199254740993", "9007199254740993"),
      9007199254740992n,
      false,
    ],
    ["an int in a list", file("int", "-5", "5"), { in: [9, 0] }, true],
    ["an int out of a list", file("int", "-5", "5"), { in: [9, -9] }, false],
    ["a double range", file("double", "-1.5", "1e-6"), { gt: 1e-6 }, false],
    ["a double at the end of a range", file("double", "-1.5", "1e-6"), { gte: 1e-6 }, true],
    ["a float below", file("float", "0.0", "2.5"), { lt: 0 }, false],
    ["a date inside", file("date", "2026-01-01", "2026-12-31"), day("2026-06-01"), true],
    ["a date outside", file("date", "2026-01-01", "2026-12-31"), day("2027-01-01"), false],
    [
      "a timestamp that a Date rounds down to the upper bound's millisecond",
      file("timestamp", "2026-12-25T09:30:00.000000", "2026-12-25T09:30:00.123456"),
      { gt: day("2026-12-25T09:30:00.123Z") },
      true,
    ],
    [
      "a timestamp past the upper bound's millisecond",
      file("timestamp", "2026-12-25T09:30:00.000000", "2026-12-25T09:30:00.123456"),
      { gt: day("2026-12-25T09:30:00.124Z") },
      false,
    ],
    [
      "a timestamptz before the lower bound",
      file("timestamptz", "2026-12-25T01:20:00.123456Z", "2026-12-25T01:20:00.123456Z"),
      { lt: day("2026-12-25T01:20:00.123Z") },
      false,
    ],
    [
      "a timestamptz at the lower bound's millisecond",
      file("timestamptz", "2026-12-25T01:20:00.123456Z", "2026-12-25T01:20:00.123456Z"),
      day("2026-12-25T01:20:00.123Z"),
      true,
    ],
    ["only a lower bound", file("long", "10"), 5, false],
    ["only an upper bound", file("long", undefined, "10"), 5, true],
  ])("compares %s", (_, f, condition, expected) => {
    expect(kept(f, condition)).toBe(expected);
  });

  it.each<[string, DataFile, Condition]>([
    ["no bounds", file("long"), 5],
    ["a decimal", file("decimal(18,2)", "1.00", "2.00"), 99],
    ["a boolean", file("boolean", "false", "false"), true],
    ["a time", file("time", "09:30:00.000000", "09:30:00.000000"), "23:00:00"],
    ["a value of another type", file("long", "10", "20"), "99"],
    ["a list with a value of another type", file("string", "b", "d"), { in: ["z", 1] }],
    ["an integer written another way", file("long", "1e3", "2e3"), 5],
    ["a number that is not finite", file("double", "NaN", "NaN"), 5],
    ["a date written another way", file("date", "20260101", "20261231"), day("2030-01-01")],
    [
      "a timestamp without microseconds",
      file("timestamp", "2026-12-25 09:30:00", "2026-12-25 09:30:00"),
      day("2030-01-01"),
    ],
    ["a column the table lacks", { key: "f", rows: 1, bytes: 1, columns: [] }, 5],
    ["a file without the table's columns", { key: "f", rows: 1, bytes: 1 }, 5],
  ])("keeps a file with %s", (_, f, condition) => {
    expect(kept(f, condition)).toBe(true);
  });

  it("refuses a condition of another shape", () => {
    expect(() => filesFor([], "c", { between: [1, 2] } as never)).toThrow("a condition takes");
  });
});

describe("readTable with bounds in the manifest", () => {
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

  it("reads the same rows as without them, and opens only the files that can match", async () => {
    const version = await open(store);
    const bare: Version = {
      ...version,
      manifest: {
        ...version.manifest,
        resources: version.manifest.resources.map((r) => ({
          ...r,
          ...(r["fdl:files"]
            ? { "fdl:files": r["fdl:files"].map(({ lower: _l, upper: _u, ...f }) => f) }
            : {}),
        })),
      },
    };
    for (const [table, column, condition] of conditions) {
      const where = [column, condition] as const;
      expect(await readTable(store, version, table, { where })).toEqual(
        await readTable(store, bare, table, { where }),
      );
    }
    const opened = new Set<string>();
    const counting: Store = {
      ...store,
      range: (key, offset, length) => {
        opened.add(key);
        return store.range(key, offset, length);
      },
    };
    expect(await readTable(counting, version, "main.renamed", { where: ["b", 11] })).toHaveLength(
      1,
    );
    const [low, middle, high] = tableFiles(version, "main.renamed") ?? [];
    expect([low, middle, high].map((f) => opened.has(f?.key ?? ""))).toEqual([false, true, false]);
  });
});
