import { batchRanges } from "./ranges.js";
import { datasetRoot, FdlError, type RequestOptions } from "./repo.js";

// Manifest references must not carry credentials to a different dataset.
function scoped(path: string, base: string) {
  const url = new URL(path);
  if (
    !url.href.startsWith(base) ||
    url.href.includes("?") ||
    url.href.includes("#") ||
    /%(?:25|2f|5c)/i.test(url.pathname)
  )
    throw new FdlError("Iceberg URL outside dataset");
  return url.href;
}

export type RangeOptions = {
  /** Combine concurrent Parquet reads at the cost of extra bytes. Off by default. */
  coalesceRanges?: boolean;
  /** Predict the static FDL manifest paths when loading a table. */
  prefetchMetadata?: boolean;
};

export function transport(
  url: string,
  { fetch: send = globalThis.fetch, token, coalesceRanges }: RequestOptions & RangeOptions,
) {
  const base = datasetRoot(url, token);
  // Immutable objects only. Keep the budget local to a single authenticated reader.
  const manifests = new Map<string, ArrayBuffer>();
  const ranges = new Map<string, ArrayBuffer>();
  const budget = 4 * 1024 * 1024;
  let used = 0;
  function remember(key: string, data: ArrayBuffer) {
    if (data.byteLength > budget || ranges.has(key)) return;
    for (const [oldest, bytes] of ranges) {
      if (used + data.byteLength <= budget && ranges.size < 1024) break;
      ranges.delete(oldest);
      used -= bytes.byteLength;
    }
    ranges.set(key, data.slice(0));
    used += data.byteLength;
  }
  async function request(path: string, init: RequestInit = {}) {
    init.signal?.throwIfAborted();
    const headers = new Headers(init.headers);
    if (token) headers.set("Authorization", "Bearer " + token);
    const response = await send(scoped(path, base), { ...init, headers, redirect: "manual" });
    init.signal?.throwIfAborted();
    return response;
  }

  async function reader(path: string, length?: number, signal?: AbortSignal) {
    signal?.throwIfAborted();
    const target = scoped(path, base);
    // Icebird consumes the entire manifest list. Its GET also supplies the size.
    // Cache completed bytes only. Icebird's cached handles would retain a query's signal.
    const avro = target.endsWith(".avro");
    let full = avro ? manifests.get(target) : undefined;
    if (full && length !== undefined && length !== full.byteLength)
      throw new FdlError("inconsistent manifest size");
    if (full) length = full.byteLength;
    if (length === undefined && avro) {
      const response = await request(target, { signal });
      if (response.status !== 200)
        throw new FdlError("HTTP " + response.status + " reading manifest");
      full = await response.arrayBuffer();
      signal?.throwIfAborted();
      manifests.set(target, full);
      length = full.byteLength;
    }
    if (length === undefined) {
      const response = await request(target, { method: "HEAD", signal });
      if (!response.ok)
        throw new FdlError("HTTP " + response.status + " reading Iceberg object size");
      const size = response.headers.get("content-length");
      if (!size || !/^\d+$/.test(size)) throw new FdlError("missing or invalid Content-Length");
      length = Number(size);
    }
    const byteLength = length;
    if (!Number.isSafeInteger(byteLength) || byteLength < 0)
      throw new FdlError("invalid Iceberg size");
    const prefix = target + "#" + byteLength + ":";
    const wholeKey = prefix + "0:" + byteLength;
    async function fetchRange(start: number, end: number) {
      const response = await request(target, {
        signal,
        headers: { Range: "bytes=" + start + "-" + (end - 1) },
      });
      if (response.status !== 206 && response.status !== 200)
        throw new FdlError("HTTP " + response.status + " reading Iceberg range");
      const data = await response.arrayBuffer();
      signal?.throwIfAborted();
      if (response.status === 200 && data.byteLength === byteLength) {
        full = data;
        return full.slice(start, end);
      }
      const range = response.headers.get("content-range");
      if (
        response.status !== 206 ||
        data.byteLength !== end - start ||
        (range !== null && range !== "bytes " + start + "-" + (end - 1) + "/" + byteLength)
      )
        throw new FdlError("invalid Iceberg range response");
      // A small file arrives whole with its footer. Keep it for the row groups
      if (start === 0 && end === byteLength) full = data;
      return data;
    }
    const read =
      coalesceRanges === true && target.endsWith(".parquet") ? batchRanges(fetchRange) : fetchRange;
    return {
      byteLength,
      async slice(start: number, end = byteLength) {
        signal?.throwIfAborted();
        if (
          !Number.isSafeInteger(start) ||
          !Number.isSafeInteger(end) ||
          start < 0 ||
          end < start ||
          end > byteLength
        )
          throw new FdlError("invalid Iceberg range");
        if (end === start) return new ArrayBuffer(0);
        if (full) return full.slice(start, end);
        const whole = ranges.get(wholeKey);
        if (whole) {
          ranges.delete(wholeKey);
          ranges.set(wholeKey, whole);
          full = whole;
          return whole.slice(start, end);
        }
        const key = prefix + start + ":" + end;
        const saved = ranges.get(key);
        if (saved) {
          ranges.delete(key);
          ranges.set(key, saved);
          return saved.slice(0);
        }
        const data = await read(start, end);
        signal?.throwIfAborted();
        if (avro && full) manifests.set(target, full);
        if (!avro) {
          if (full && byteLength <= budget) remember(wholeKey, full);
          else remember(key, data);
        }
        return data;
      },
    };
  }
  return { request, reader };
}
