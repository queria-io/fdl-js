import * as iceberg from "../src/iceberg.js";
import { open as openVersion } from "../src/repo.js";
import { readTableColumns, readTable } from "../src/table.js";
import { expect, it, vi } from "vitest";
import { fileStore } from "../src/node.js";
import { openParquet, readRows, readWhere } from "../src/parquet.js";

const dir = fileStore(new URL("./fixture/", import.meta.url).pathname);
const key = "precision.parquet";
const exact = { decimalAsString: true, timestampAsMicros: true };
const open = async () => openParquet(dir, { key, bytes: (await dir.size(key))!, rows: 4 }, exact);

it("keeps 38 decimal digits and adjacent microseconds, including before the epoch", async () => {
  const file = await open();
  const rows = await readRows(file);
  expect(rows).toEqual([
    {
      amount: "90071992547409.93",
      wide: "-1234567890123456789012345678.0000000500",
      stamp: -1n,
      instant: 1709200862123457n,
    },
    { amount: "9.99", wide: "0.0000000001", stamp: 1n, instant: 1709200862123458n },
    { amount: "10.00", wide: "-0.0000000001", stamp: 2n, instant: 1709200862123459n },
    { amount: null, wide: null, stamp: null, instant: null },
  ]);
  const legacy = await readRows<{ wide: number; instant: Date }>(file, {
    decimalAsString: false,
    timestampAsMicros: false,
  });
  expect(legacy[0]!.wide.toFixed(10)).not.toEqual(rows[0]!.wide);
  expect(legacy[0]!.instant).toBeInstanceOf(Date);
  expect(new Set(legacy.slice(0, 3).map((r) => r.instant.getTime())).size).toBe(1);
});

it("filters exact rows numerically without relying on rounded footer statistics", async () => {
  const file = await open();
  expect(await readWhere(file, "amount", { gt: "9.99", lte: "10" }, [])).toEqual([
    { amount: "10.00" },
  ]);
  expect(await readWhere(file, "wide", "-1234567890123456789012345678.00000005", [])).toEqual([
    { wide: "-1234567890123456789012345678.0000000500" },
  ]);
  expect(
    await readWhere(file, "instant", { in: [1709200862123457n, 1709200862123459n] }, [], {
      rowStart: 1,
      rowEnd: 3,
    }),
  ).toEqual([{ instant: 1709200862123459n }]);
  expect(await readWhere(file, "stamp", { lt: 0n }, [])).toEqual([{ stamp: -1n }]);
  await expect(readWhere(file, "stamp", new Date())).rejects.toThrow("bigint");
  await expect(readWhere(file, "amount", 10)).rejects.toThrow("decimal string");
});

it("uses raw values for table filters, position deletes and column output", async () => {
  const base = fileStore(new URL("./fixture/rest-repo/", import.meta.url).pathname);
  const version = await openVersion(base);
  const source = await iceberg.openIceberg(version, "main.renamed");
  const columns = [
    { id: 0, name: "amount", type: "decimal(18, 2)" },
    { id: 1, name: "wide", type: "decimal(38, 10)" },
    { id: 2, name: "stamp", type: "timestamp" },
    { id: 3, name: "instant", type: "timestamptz" },
  ];
  // Substitute only catalog discovery. Read real Parquet through both public table APIs.
  const pinned = { ...version, store: dir };
  const table = vi.spyOn(iceberg, "openIceberg").mockResolvedValue({ ...source!, columns });
  const files = vi
    .spyOn(iceberg, "dataFiles")
    .mockResolvedValue([
      { key, bytes: (await dir.size(key))!, rows: 4, deleted: new Set([1]), columns },
    ]);
  try {
    const result = await readTableColumns(dir, pinned, "main.payments", exact);
    expect(result.columns.amount!.values).toEqual(["90071992547409.93", "10.00", null]);
    expect(result.columns.instant).toEqual({
      values: BigInt64Array.of(1709200862123457n, 1709200862123459n, 0n),
      valid: Uint8Array.of(1, 1, 0),
    });
    expect(
      await readTable(dir, pinned, "main.payments", {
        ...exact,
        columns: ["instant"],
        where: ["amount", { lt: "11" }],
      }),
    ).toEqual([{ amount: "10.00", instant: 1709200862123459n }]);
  } finally {
    table.mockRestore();
    files.mockRestore();
  }
});
