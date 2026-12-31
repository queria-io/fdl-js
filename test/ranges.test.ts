import { expect, it } from "vitest";
import type { ColumnChunk, ParquetScanOptions } from "hyparquet";
import { lazyRanges, mergeRanges, planScan } from "../src/ranges.js";

function options(count?: bigint): ParquetScanOptions {
  const chunk = (name: string, start: bigint): ColumnChunk => ({
    file_offset: 0n,
    meta_data: {
      path_in_schema: [name],
      type: "INT32",
      codec: "SNAPPY",
      encodings: ["PLAIN"],
      num_values: 32768n,
      total_uncompressed_size: 131072n,
      total_compressed_size: 8192n,
      data_page_offset: start + 100n,
      dictionary_page_offset: start,
      statistics: { distinct_count: count },
      bloom_filter_offset: 800000n,
      bloom_filter_length: 80,
    },
  });
  return {
    file: {
      byteLength: 1000000,
      slice: async (start, end) => new ArrayBuffer((end ?? 1000000) - start),
    },
    columns: ["a", "b"],
    pruningFilter: { a: { $eq: 3 } },
    useBloomFilters: true,
    metadata: {
      num_rows: 32768n,
      version: 1,
      metadata_length: 500,
      schema: [],
      row_groups: [
        {
          num_rows: 32768n,
          total_byte_size: 262144n,
          columns: [chunk("a", 100n), chunk("b", 12100n)],
        },
      ],
    },
  };
}

it("skips only the dense predicate's Bloom read and shares its range with the projection", async () => {
  const input = options(32n);
  const calls: number[][] = [];
  input.file.slice = async (start, end = 1000000) => {
    calls.push([start, end]);
    return Uint8Array.from({ length: end - start }, (_, i) => start + i).buffer;
  };
  const result = planScan(input);
  const columns = result.metadata?.row_groups[0].columns;
  expect(columns?.[0].meta_data?.bloom_filter_offset).toBeUndefined();
  expect(columns?.[1].meta_data?.bloom_filter_offset).toBe(800000n);
  expect(input.metadata?.row_groups[0].columns[0].meta_data?.bloom_filter_offset).toBe(800000n);
  expect(result.pruningFilter).toBe(input.pruningFilter);
  expect(calls).toEqual([]);
  const [a, b] = await Promise.all([result.file.slice(100, 8292), result.file.slice(12100, 20292)]);
  expect(calls).toEqual([[100, 20292]]);
  expect(new Uint8Array(a)[0]).toBe(100);
  expect(new Uint8Array(b)[0]).toBe(12100 % 256);
  await result.file.slice(30000, 31000);
  expect(calls.at(-1)).toEqual([30000, 31000]);
});

it.each([undefined, 0n, 65n, 3000n])(
  "keeps sparse or uncertain scans independent (%s)",
  (count) => {
    const input = options(count);
    const result = planScan(input);
    expect(result.file).toBe(input.file);
    expect(result.metadata?.row_groups[0].columns[0].meta_data?.bloom_filter_offset).toBe(800000n);
  },
);

it("respects page indexes and small files", () => {
  const input = options(5n);
  const chunk = input.metadata?.row_groups[0].columns[0];
  if (!chunk) throw Error("missing test column");
  chunk.offset_index_offset = 15000n;
  expect(planScan(input).file).toBe(input.file);
  const small = { ...input, file: { ...input.file, byteLength: 1024 } };
  expect(planScan(small)).toBe(small);
});

it("bounds both absolute and relative excess bytes", () => {
  const pair = (gap: number, size: number) =>
    mergeRanges([
      { start: 0, end: size },
      { start: size + gap, end: 2 * size + gap },
    ]);
  expect(pair(32768, 8192)).toHaveLength(1);
  expect(pair(32769, 9000)).toHaveLength(2);
  expect(pair(500, 100)).toHaveLength(2);
  expect(pair(1, 1048576)).toHaveLength(2);
});

it("propagates failed range reads", async () => {
  const file = lazyRanges(
    {
      byteLength: 500,
      slice: async () => {
        throw Error("offline");
      },
    },
    [{ start: 0, end: 400 }],
  );
  await expect(file.slice(1, 5)).rejects.toThrow("offline");
});

it("decides separately for each group and keeps the original plan outside equality filters", () => {
  const input = options(32n);
  const sparse = options(3200n).metadata?.row_groups[0];
  if (!input.metadata || !sparse) throw Error("missing test metadata");
  input.metadata.row_groups.push(sparse);
  input.metadata.num_rows += sparse.num_rows;
  const planned = planScan(input);
  expect(
    planned.metadata?.row_groups.map((g) => g.columns[0].meta_data?.bloom_filter_length),
  ).toEqual([undefined, 80]);
  const range = { ...input, pruningFilter: { a: { $gt: 2 } } };
  expect(planScan(range)).toBe(range);
});

it("does not enlarge a partial read of an unmerged oversized column", async () => {
  const requests: number[] = [];
  const file = lazyRanges(
    {
      byteLength: 3000000,
      slice: async (start, end = 3000000) => {
        requests.push(end - start);
        return new ArrayBuffer(end - start);
      },
    },
    [{ start: 0, end: 3000000 }],
  );
  await file.slice(0, 100);
  expect(requests).toEqual([100]);
});
