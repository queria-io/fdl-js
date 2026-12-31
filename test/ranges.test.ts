import { it, expect } from "vitest";
import { rangeReader } from "../src/ranges.js";
import { fileStore } from "../src/node.js";

it("joins concurrent reads within the gap budget and returns each requested slice", async () => {
  const data = Uint8Array.from({ length: 32 }, (_, i) => i);
  const requests: number[][] = [];
  const store = {
    ...fileStore("."),
    range: async (_key: string, start: number, length: number) => {
      requests.push([start, length]);
      return data.slice(start, start + length).buffer;
    },
  };
  const read = rangeReader(store, "data.parquet", { maxGapBytes: 2 });
  const ranges = [
    [8, 10],
    [1, 6],
    [3, 5],
    [13, 15],
  ] as const;
  const result = await Promise.all(ranges.map(([a, b]) => read(a, b)));
  expect(result.map((b) => new Uint8Array(b))).toEqual(ranges.map(([a, b]) => data.slice(a, b)));
  expect(requests).toEqual([
    [1, 9],
    [13, 2],
  ]);
});
