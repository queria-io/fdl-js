import { parseSql } from "squirreling";
import { expect, it } from "vitest";
import { manifestLimits, mayMatch, statisticLimits, type Limits } from "../src/prune.js";

const where = (text: string) => {
  const statement = parseSql({ query: "SELECT * FROM t WHERE " + text });
  return statement.type === "select" ? statement.where : undefined;
};
const long = (n: bigint) => new Uint8Array(new BigInt64Array([n]).buffer);
const utf8 = (s: string) => new TextEncoder().encode(s);
/** A file with id 10..20, code "b".."d", amount -1.50..2.25 (two decimal places) and no bounds for name */
const columns = new Map([
  ["id", { id: 1, type: "long" }],
  ["code", { id: 2, type: "string" }],
  ["amount", { id: 3, type: "decimal(18, 2)" }],
  ["name", { id: 4, type: "string" }],
  ["day", { id: 5, type: "date" }],
]);
const lower = [
  { key: 1, value: long(10n) },
  { key: 2, value: utf8("b") },
  { key: 3, value: Uint8Array.of(0xff, 0x6a) },
];
const upper = { 1: long(20n), 2: utf8("d"), 3: Uint8Array.of(0x00, 0xe1) };
const file = (name: string) => {
  const column = columns.get(name);
  return column && manifestLimits(column, lower, upper);
};
const keeps = (text: string, limits: (name: string) => Limits | undefined = file) =>
  mayMatch(where(text), limits);

it("reads Iceberg bounds as integers of either byte order", () => {
  expect(file("id")).toEqual({ type: "long", lower: 10n, upper: 20n });
  expect(file("amount")).toEqual({ type: "decimal(18,2)", lower: -150n, upper: 225n });
  expect(file("name")).toEqual({ type: "string", lower: undefined, upper: undefined });
});

it.each([
  "id = 9",
  "id = 21",
  "id < 10",
  "id <= 9",
  "id > 20",
  "id >= 21",
  "9 = id",
  "10 > id",
  "id IN (1, 2, 30)",
  "code = 'a'",
  "code = 'da'",
  "code IN ('a', 'e')",
  "amount = 226n",
  "amount < -150n",
  "amount > 225n",
  "name = 'x' AND id = 9",
  "id >= 10 AND (code = 'c' AND id > 20)",
])("skips a file that cannot hold a row where %s", (text) => {
  expect(keeps(text)).toBe(false);
});

it.each([
  "id = 10",
  "id = 20",
  "id < 11",
  "id <= 10",
  "id > 19",
  "id >= 20",
  "id <> 15",
  "id = 9.5",
  "id IN (1, 15)",
  "id NOT IN (15)",
  "id = 9 OR code = 'c'",
  "id + 1 = 5",
  "id IS NULL",
  "code = 'b'",
  "code = 'cz'",
  "code = 'd'",
  "code < 'a'",
  "code > 'z'",
  "code LIKE 'z%'",
  "amount = -150n",
  "amount >= 225n",
  "amount = 300",
  "name = 'x'",
  "day = '2020-01-01'",
  "other = 1",
  "t.id = 9",
])("keeps a file that may hold a row where %s", (text) => {
  expect(keeps(text)).toBe(true);
});

it("uses row group statistics, but not a rounded decimal", () => {
  const group = (name: string) =>
    name === "id"
      ? statisticLimits("long", 10n, 20)
      : name === "code"
        ? statisticLimits("string", "b", "d")
        : name === "amount"
          ? statisticLimits("decimal(18, 2)", -1.5, 2.25)
          : name === "stamp"
            ? statisticLimits("timestamp", 1_000_001n, 1_000_002n)
            : undefined;
  for (const text of ["id = 21", "id < 10", "code = 'e'", "stamp = 1000000n", "stamp > 1000002n"])
    expect(keeps(text, group), text).toBe(false);
  for (const text of ["id = 20", "code = 'c'", "amount = 900n", "stamp = 1000001n"])
    expect(keeps(text, group), text).toBe(true);
});
