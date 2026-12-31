import { expect, it } from "vitest";
import { transport } from "../src/transport.js";
import { batchRanges } from "../src/ranges.js";

const root = "https://example.org/lake/";
function setup(coalesceRanges?: boolean, path = "data.parquet") {
  const calls: string[] = [];
  const fetch = async (_url: string, init?: RequestInit) => {
    const range = new Headers(init?.headers).get("range") ?? "";
    calls.push(range);
    const [start, end] = range.slice(6).split("-").map(Number);
    const bytes = Uint8Array.from({ length: end - start + 1 }, (_, i) => start + i);
    return new Response(bytes, {
      status: 206,
      headers: { "content-range": range.replace("=", " ") + "/1000000" },
    });
  };
  const io = transport(root, { fetch, coalesceRanges });
  return { calls, open: () => io.reader(root + path, 1000000) };
}

it.each([undefined, false, true])("coalesces only on explicit opt-in (%s)", async (enabled) => {
  const { calls, open } = setup(enabled);
  const file = await open();
  const [b, a] = await Promise.all([file.slice(12100, 20292), file.slice(100, 8292)]);
  expect(calls).toEqual(enabled ? ["bytes=100-20291"] : ["bytes=12100-20291", "bytes=100-8291"]);
  expect(a.byteLength).toBe(8192);
  expect(b.byteLength).toBe(8192);
  expect(new Uint8Array(a)[8191]).toBe(8291 % 256);
  expect(new Uint8Array(b)[0]).toBe(12100 % 256);
  new Uint8Array(a).fill(0);
  expect(new Uint8Array(await (await open()).slice(100, 8292))[0]).toBe(100);
  expect(calls).toHaveLength(enabled ? 1 : 2);
});

it("leaves manifests, sequential reads and independent handles alone", async () => {
  const manifest = setup(true, "data.avro");
  const avro = await manifest.open();
  await Promise.all([avro.slice(0, 5), avro.slice(6, 10)]);
  expect(manifest.calls).toHaveLength(2);
  const { calls, open } = setup(true);
  const one = await open(),
    two = await open();
  await Promise.all([one.slice(0, 5), two.slice(6, 10)]);
  await one.slice(10, 20);
  await one.slice(21, 30);
  expect(calls).toHaveLength(4);
});

it("bounds gaps, span and cumulative excess bytes", async () => {
  const calls: number[][] = [];
  const slice = batchRanges(async (start, end) => {
    calls.push([start, end]);
    return new ArrayBuffer(end - start);
  });
  const pair = async (gap: number, size: number) => {
    calls.length = 0;
    await Promise.all([slice(0, size), slice(size + gap, 2 * size + gap)]);
    return calls.length;
  };
  expect(await pair(32768, 8192)).toBe(1);
  expect(await pair(32769, 9000)).toBe(2);
  expect(await pair(500, 100)).toBe(2);
  expect(await pair(1, 1048576)).toBe(2);
  calls.length = 0;
  await Promise.all([slice(0, 10), slice(50, 60), slice(100, 110)]);
  expect(calls).toEqual([
    [0, 60],
    [100, 110],
  ]);
});

it("rejects the whole group on a bad response and retries on the next read", async () => {
  let calls = 0;
  const io = transport(root, {
    coalesceRanges: true,
    fetch: async () => new Response(new Uint8Array(++calls === 1 ? 3 : 10), { status: 206 }),
  });
  const file = await io.reader(root + "data.parquet", 100);
  const read = () => Promise.allSettled([file.slice(0, 4), file.slice(6, 10)]);
  expect((await read()).map((r) => r.status)).toEqual(["rejected", "rejected"]);
  expect((await read()).map((r) => r.status)).toEqual(["fulfilled", "fulfilled"]);
  expect(calls).toBe(2);
});
