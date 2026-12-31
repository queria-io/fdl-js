import { expect, it, vi } from "vitest";
import { FdlError } from "../src/index.js";
import { transport } from "../src/transport.js";

const root = "https://example.org/dataset/";
const url = root + "data.parquet";
it("uses the injected transport for catalog requests, HEAD and bounded Range reads", async () => {
  const calls: string[] = [];
  const fetch = async (path: string, init?: RequestInit) => {
    expect(init?.redirect).toBe("manual");
    const headers = new Headers(init?.headers);
    expect(headers.get("Authorization")).toBe("Bearer test");
    calls.push((init?.method ?? "GET") + " " + path);
    if (path.endsWith("/config")) return Response.json({});
    if (init?.method === "HEAD") return new Response(null, { headers: { "content-length": "4" } });
    expect(headers.get("Range")).toBe("bytes=1-2");
    return new Response(Uint8Array.of(8, 9), {
      status: 206,
      headers: { "content-range": "bytes 1-2/4" },
    });
  };
  const io = transport(root, { fetch, token: "test" });
  await io.request(root + "v1/config");
  const file = await io.reader(url);
  expect(file.byteLength).toBe(4);
  expect(new Uint8Array(await file.slice(1, 3))).toEqual(Uint8Array.of(8, 9));
  expect((await file.slice(4)).byteLength).toBe(0);
  await expect(file.slice(3, 5)).rejects.toThrow(FdlError);
  expect(calls).toEqual(["GET " + root + "v1/config", "HEAD " + url, "GET " + url]);
});
it("can read local full-object responses without a HEAD when size is known", async () => {
  const fetch = vi.fn(async () => new Response(Uint8Array.of(1, 2, 3, 4)));
  const reader = await transport(root, { fetch }).reader(url, 4);
  expect(new Uint8Array(await reader.slice(1, 3))).toEqual(Uint8Array.of(2, 3));
  expect(new Uint8Array(await reader.slice(2))).toEqual(Uint8Array.of(3, 4));
  expect(fetch).toHaveBeenCalledTimes(1);
});
it("refuses out-of-scope URLs before sending credentials", async () => {
  const fetch = vi.fn(async () => new Response());
  const io = transport(root, { fetch, token: "test" });
  for (const path of [
    "https://elsewhere.example/test",
    "https://example.org/dataset-2/object",
    root + "%2e%2e/data",
    root + "a%2fb",
    url + "?other=1",
  ]) {
    await expect(io.request(path)).rejects.toThrow(FdlError);
    await expect(io.reader(path, 3)).rejects.toThrow(FdlError);
  }
  expect(fetch).not.toHaveBeenCalled();
});
it("rejects wrong or missing size, short slices and mismatched offsets", async () => {
  await expect(transport(root, { fetch: async () => new Response() }).reader(url)).rejects.toThrow(
    FdlError,
  );
  for (const response of [
    new Response("x", { status: 206 }),
    new Response("xy", { status: 206, headers: { "content-range": "bytes 2-3/4" } }),
    new Response("xy"),
    new Response(null, { status: 403 }),
  ]) {
    const reader = await transport(root, { fetch: async () => response }).reader(url, 4);
    await expect(reader.slice(0, 2)).rejects.toThrow(FdlError);
  }
});

it("reads an unknown-length manifest list in one GET", async () => {
  const fetch = vi.fn(async (_path: string, init?: RequestInit) => {
    expect(init?.method ?? "GET").toBe("GET");
    return new Response(Uint8Array.of(1, 2, 3));
  });
  const file = await transport(root, { fetch }).reader(root + "snap.avro");
  expect(file.byteLength).toBe(3);
  expect(new Uint8Array(await file.slice(1))).toEqual(Uint8Array.of(2, 3));
  expect(fetch).toHaveBeenCalledTimes(1);
});

it("reuses validated ranges only within one reader and returns independent buffers", async () => {
  const fetch = vi.fn(async () => new Response(Uint8Array.of(1, 2), { status: 206 }));
  const io = transport(root, { fetch });
  const read = async () => new Uint8Array(await (await io.reader(url, 10)).slice(2, 4));
  (await read()).fill(0);
  expect(await read()).toEqual(Uint8Array.of(1, 2));
  expect(fetch).toHaveBeenCalledTimes(1);
  await (await io.reader(url, 10)).slice(3, 5);
  await (await io.reader(url, 11)).slice(2, 4);
  await (await transport(root, { fetch }).reader(url, 10)).slice(2, 4);
  expect(fetch).toHaveBeenCalledTimes(4);
});

it("retries failed reads and evicts the least recently used range at the byte limit", async () => {
  const size = 2 * 1024 * 1024;
  const fetch = vi
    .fn(async () => new Response(new Uint8Array(size), { status: 206 }))
    .mockResolvedValueOnce(new Response("short", { status: 206 }));
  const file = await transport(root, { fetch }).reader(url, 3 * size);
  const read = (i: number) => file.slice(i * size, (i + 1) * size);
  await expect(read(0)).rejects.toThrow(FdlError);
  for (const i of [0, 1, 0, 2, 0, 1]) await read(i);
  expect(fetch).toHaveBeenCalledTimes(5);
});
