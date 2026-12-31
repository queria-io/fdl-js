import { describe, expect, it } from "vitest";
import { type Columns, createColumns, readColumns } from "../src/columns.js";
import { fileStore } from "../src/node.js";
import { type Condition, openParquet, readRows, readWhere } from "../src/parquet.js";
import { type DataFile, open, tableFiles, tableNames } from "../src/repo.js";
import { readTable, readTableColumns } from "../src/table.js";

const store = fileStore(new URL("./fixture/rest-repo/", import.meta.url).pathname);
const fixtures = fileStore(new URL("./fixture/", import.meta.url).pathname);

/** The rows of columns, as readRows returns them */
const rowsOf = ({ rows, columns }: Columns) =>
  Array.from({ length: rows }, (_, i) =>
    Object.fromEntries(
      Object.entries(columns).map(([name, { values, valid }]) => [
        name,
        valid?.[i] === 0 ? null : values[i],
      ]),
    ),
  );

const fixture = async (key: string, columns?: DataFile["columns"]) => {
  const bytes = await fixtures.size(key);
  if (!bytes) throw new Error(`missing ${key}`);
  return openParquet(fixtures, { key, bytes, rows: 0, ...(columns ? { columns } : {}) });
};

describe("readTableColumns", () => {
  it("returns the rows of readTable in every version", async () => {
    for (const rev of ["1.0.0", "2.0.0", "2.0.1"]) {
      const version = await open(store, rev);
      for (const table of await tableNames(version))
        expect(rowsOf(await readTableColumns(store, version, table)), `${table} ${rev}`).toEqual(
          await readTable(store, version, table),
        );
    }
  });

  it("puts numbers in typed arrays, also in a table with no files", async () => {
    const version = await open(store);
    const { columns } = await readTableColumns(store, version, "geo.town");
    expect(columns.n).toEqual({
      values: BigInt64Array.from({ length: 10000 }, (_, i) => BigInt(i)),
    });
    expect(columns.name!.values.slice(0, 2)).toEqual(["town 0", "town 1"]);
    expect(await readTableColumns(store, version, "main.empty")).toEqual({
      rows: 0,
      columns: { x: { values: new Int32Array(0) } },
    });
  });

  it("returns long columns as numbers on request", async () => {
    const version = await open(store);
    const read = await readTableColumns(store, version, "main.widened", { longAsNumber: true });
    expect(read.columns).toEqual({
      a: { values: Float64Array.of(1, 2) },
      u: { values: Float64Array.of(4294967295, 3) },
    });
  });

  it("reads the columns and rows asked for, like readTable", async () => {
    const version = await open(store);
    const cases: { columns?: string[]; where?: [string, Condition] }[] = [
      { columns: ["name"], where: ["n", { in: [1, 9999] }] },
      { columns: ["name", "added_later"] },
      { where: ["local_government_code", "000003"] },
      { columns: ["n"], where: ["name", { prefix: "town 12" }] },
      { where: ["n", { gte: 2047, lt: 4097 }] },
      { columns: ["n"], where: ["n", -1] },
    ];
    for (const options of cases)
      expect(rowsOf(await readTableColumns(store, version, "geo.town", options))).toEqual(
        await readTable(store, version, "geo.town", options),
      );
    for (const where of [
      ["b", { gt: 8 }],
      ["c", "x"],
    ] satisfies [string, Condition][])
      expect(rowsOf(await readTableColumns(store, version, "main.renamed", { where }))).toEqual(
        await readTable(store, version, "main.renamed", { where }),
      );
  });

  it("refuses a table or columns that the version lacks", async () => {
    const version = await open(store);
    await expect(readTableColumns(store, version, "main.nope")).rejects.toThrow("no table");
    await expect(
      readTableColumns(store, version, "geo.town", { columns: ["nmae"] }),
    ).rejects.toThrow("no column nmae in geo.town");
    await expect(
      readTableColumns(store, version, "geo.town", { where: ["nmae", 1] }),
    ).rejects.toThrow("no column nmae");
  });
});

describe("readColumns", () => {
  it("reads a range of rows without the deleted ones", async () => {
    const version = await open(store);
    const [town] = (await tableFiles(version, "geo.town"))!;
    const [gone] = (await tableFiles(version, "main.gone"))!;
    for (const [file, ranges] of [
      [
        town!,
        [
          [0, 1],
          [2047, 4100],
          [9990, 20000],
          [5, 5],
          [20000, 20001],
        ],
      ],
      [
        gone!,
        [
          [0, 6],
          [4, 10],
          [0, 3],
        ],
      ],
    ] satisfies [DataFile, number[][]][]) {
      const parquet = await openParquet(store, file);
      for (const [rowStart, rowEnd] of ranges)
        expect(
          rowsOf(await readColumns(parquet, { rowStart: rowStart!, rowEnd: rowEnd! })),
        ).toEqual(await readRows(parquet, { rowStart: rowStart!, rowEnd: rowEnd! }));
    }
  });

  it("combines a range with a condition", async () => {
    const parquet = await openParquet(
      store,
      (await tableFiles(await open(store), "geo.town"))![0]!,
    );
    const { columns } = await readColumns(parquet, {
      rowStart: 1500,
      rowEnd: 5000,
      columns: ["n"],
      where: ["local_government_code", { in: ["000001", "000005"] }],
      longAsNumber: true,
    });
    expect([...columns.n!.values]).toEqual(Array.from({ length: 500 }, (_, i) => 1500 + i));
  });

  it("reads a file without the table's columns", async () => {
    const parquet = await fixture("kinds.parquet");
    const read = await readColumns(parquet, { columns: ["n"], where: ["kind", "z"] });
    expect(rowsOf(read)).toEqual(await readWhere(parquet, "kind", "z", ["n"]));
    const decimals = await fixture("decimal.parquet");
    for (const decimalAsString of [false, true])
      expect(rowsOf(await readColumns(decimals, { decimalAsString }))).toEqual(
        // A null struct or map is undefined in a row, and null in a column as every other value
        (await readRows(decimals, { decimalAsString })).map((row) =>
          Object.fromEntries(Object.entries(row).map(([name, v]) => [name, v ?? null])),
        ),
      );
  });

  it("filters and returns exact decimals without rounding to a number", async () => {
    const parquet = await fixture("decimal.parquet", [
      { id: 0, name: "amount", type: "decimal(18, 2)" },
    ]);
    const read = await readColumns(parquet, {
      decimalAsString: true,
      where: ["amount", { gt: "90071992547409.92" }],
    });
    expect(read.columns.amount!.values).toEqual(["90071992547409.93"]);
  });

  it("reports failed Parquet reads", async () => {
    const [file] = (await tableFiles(await open(store), "geo.town"))!;
    const parquet = await openParquet(store, file!);
    const broken = {
      ...parquet,
      file: { ...parquet.file, slice: () => Promise.reject(new Error("offline")) },
    };
    await expect(readColumns(broken)).rejects.toThrow("offline");
  });
});

describe("createColumns", () => {
  it("preserves validity and exact values across batches and trims unused capacity", () => {
    const output = createColumns(
      [
        { name: "t", type: "timestamptz" },
        { name: "amount", type: "decimal(38, 2)" },
        { name: "i", type: "int" },
      ],
      { timestampAsMicros: true, decimalAsString: true },
      2,
    );
    const batches = [
      [
        [null, -1n],
        ["9007199254740993.01", null],
        [0, 1],
      ],
      [[9007199254740993n], ["0.01"], [null]],
    ];
    for (const batch of batches)
      output.append(batch[0]!.length, (column, row) => batch[column]![row]);
    expect(output.finish()).toEqual({
      rows: 3,
      columns: {
        t: { values: BigInt64Array.of(0n, -1n, 9007199254740993n), valid: Uint8Array.of(0, 1, 1) },
        amount: { values: ["9007199254740993.01", null, "0.01"] },
        i: { values: Int32Array.of(0, 1, 0), valid: Uint8Array.of(1, 1, 0) },
      },
    });
  });

  it("rejects loss of integer precision when longAsNumber is enabled", () => {
    const output = createColumns([{ name: "n", type: "long" }], { longAsNumber: true });
    expect(() => output.append(1, () => 9007199254740993n)).toThrow("does not fit");
  });
});
