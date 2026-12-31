import { datasetRoot, FdlError, type ResolveOptions } from "./repo.js";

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

export function transport(url: string, { fetch: send = globalThis.fetch, token }: ResolveOptions) {
  const base = datasetRoot(url);
  async function request(path: string, init: RequestInit = {}) {
    const headers = new Headers(init.headers);
    if (token) headers.set("Authorization", "Bearer " + token);
    return send(scoped(path, base), { ...init, headers, redirect: "manual" });
  }

  async function reader(path: string, length?: number) {
    const target = scoped(path, base);
    if (length === undefined) {
      const response = await request(target, { method: "HEAD" });
      if (!response.ok)
        throw new FdlError("HTTP " + response.status + " reading Iceberg object size");
      const size = response.headers.get("content-length");
      if (!size || !/^\d+$/.test(size)) throw new FdlError("missing or invalid Content-Length");
      length = Number(size);
    }
    const byteLength = length;
    if (!Number.isSafeInteger(byteLength) || byteLength < 0)
      throw new FdlError("invalid Iceberg size");
    let full: ArrayBuffer | undefined;
    return {
      byteLength,
      async slice(start: number, end = byteLength) {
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
        const response = await request(target, {
          headers: { Range: "bytes=" + start + "-" + (end - 1) },
        });
        if (response.status !== 206 && response.status !== 200)
          throw new FdlError("HTTP " + response.status + " reading Iceberg range");
        const data = await response.arrayBuffer();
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
      },
    };
  }
  return { request, reader };
}
