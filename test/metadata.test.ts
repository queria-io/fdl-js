import { expect, it, vi } from "vitest";
import { metadataCache } from "../src/metadata.js";

const table = "rest/abcd/v1/namespaces/main/tables/sales";
const list = "catalog/abcd/main.sales/metadata/snap-1.avro";
const manifest = "catalog/abcd/main.sales/metadata/data.avro";
function source(size = 16) {
  return {
    id: "https://data.example/a/",
    text: vi.fn(async (_key: string): Promise<string | null> => "metadata"),
    range: vi.fn(
      async (_key: string, start: number, length: number) =>
        new ArrayBuffer(Math.min(size - start, length)),
    ),
    size: vi.fn(async (_key: string) => size),
  };
}

it("reads a small list once and reuses only metadata for the same dataset and commit", async () => {
  const wrap = metadataCache();
  const raw = source();
  const first = wrap(raw);
  await first.text(table);
  expect(await first.size(list)).toBe(16);
  const bytes = await first.range(list, 0, 16);
  new Uint8Array(bytes)[0] = 1;
  await first.range(manifest, 0, 16);
  const next = wrap(raw);
  await next.text(table);
  await next.size(list);
  expect(new Uint8Array(await next.range(list, 0, 16))[0]).toBe(0);
  await next.range(manifest, 0, 16);
  expect(raw.range).toHaveBeenCalledTimes(2);
  expect(raw.size).not.toHaveBeenCalled();
  expect(raw.text).toHaveBeenCalledTimes(1);
  await wrap({ ...raw, id: "https://data.example/b/" }).text(table);
  await next.text(table.replace("abcd", "abcd1"));
  expect(raw.text).toHaveBeenCalledTimes(3);
  raw.range.mockClear();
  for (const s of [first, next]) {
    await s.text("datapackage.json");
    await s.text("datapackage-abcd.json");
    await s.range("tables/main/sales/a.parquet", 0, 16);
    await s.range("catalog/abcd/main.sales/data/deletes.puffin", 0, 16);
  }
  expect(raw.text).toHaveBeenCalledTimes(7);
  expect(raw.range).toHaveBeenCalledTimes(4);
});
it("expires entries without refreshing on hits and retries misses", async () => {
  const raw = source();
  const store = metadataCache()(raw);
  const clock = vi.spyOn(Date, "now").mockReturnValue(0);
  try {
    raw.text.mockResolvedValueOnce(null);
    expect(await store.text(table)).toBeNull();
    await store.text(table);
    clock.mockReturnValue(29999);
    await store.text(table);
    clock.mockReturnValue(30000);
    await store.text(table);
    expect(raw.text).toHaveBeenCalledTimes(3);
  } finally {
    clock.mockRestore();
  }
});
it("does not mistake a capped range for the complete list", async () => {
  const raw = source(300000);
  const store = metadataCache()(raw);
  expect(await store.size(list)).toBe(300000);
  expect(raw.size).toHaveBeenCalledTimes(1);
  expect((await store.range(list, 0, 300000)).byteLength).toBe(300000);
});

it("starts both Avro reads before the table response and keeps probes request-local", async () => {
  const raw = source();
  const wrap = metadataCache();
  const first = wrap(raw);
  const reading = first.text(table);
  expect(raw.text).toHaveBeenCalledWith(table);
  expect(raw.range.mock.calls.map(([key]) => key)).toEqual([list, manifest]);
  await reading;
  // Another request cannot borrow unconfirmed speculative bytes.
  await wrap(raw).range(manifest, 0, 16);
  expect(raw.range).toHaveBeenCalledTimes(3);
});

it("follows nonstandard paths and ignores failed predictions", async () => {
  const raw = source();
  raw.range.mockRejectedValueOnce(new Error("missing")).mockRejectedValueOnce(new Error("missing"));
  const store = metadataCache()(raw);
  await store.text(table);
  const other = list.replace("snap-1", "snap-42");
  expect(await store.size(other)).toBe(16);
  expect((await store.range(other, 0, 16)).byteLength).toBe(16);
  expect((await store.range(manifest, 0, 16)).byteLength).toBe(16);
  expect(raw.range.mock.calls.map(([key]) => key)).toEqual([list, manifest, other, manifest]);
});

it("requests only the suffix of a large predicted data manifest", async () => {
  const raw = source(300000);
  const store = metadataCache()(raw);
  await store.text(table);
  expect((await store.range(manifest, 0, 300000)).byteLength).toBe(300000);
  const cap = 256 * 1024 + 1;
  expect(raw.range).toHaveBeenLastCalledWith(manifest, cap, 300000 - cap);
});

it("does not guess paths for a multi-level namespace", async () => {
  const raw = source();
  await metadataCache()(raw).text(table.replace("main", "a%1Fb"));
  expect(raw.range).not.toHaveBeenCalled();
});
