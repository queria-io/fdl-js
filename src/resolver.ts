import { catalogAt } from "./catalog.js";
import { metadataCache } from "./metadata.js";
import { COMMIT, datasetRoot, FdlError, type RequestOptions } from "./repo.js";
import { transport, type RangeOptions } from "./transport.js";

export async function openCatalog(url: string, options: RequestOptions & RangeOptions) {
  const catalogUrl = datasetRoot(url).slice(0, -1);
  const split = catalogUrl.lastIndexOf("/rest/");
  const commit = catalogUrl.slice(split + 6);
  if (split < 0 || !COMMIT.test(commit)) throw new FdlError("expected a pinned /rest/<commit> URL");
  const root = catalogUrl.slice(0, split + 1);
  const io = transport(root, options);
  const load = await catalogAt(catalogUrl, io, options.signal);
  const wrap = options.prefetchMetadata ? metadataCache() : undefined;
  // Once REST selects a shared snapshot, stop guessing commit-relative
  // paths. The catalog already retains parsed responses. Leave cache space
  // for the two verified manifests per table.
  let sawShared = false;
  function session(signal?: AbortSignal) {
    // Completed metadata can cross queries. Speculative requests and cancellation cannot.
    const store = wrap?.({
      id: root,
      async text(key) {
        const res = await io.request(root + key, { signal });
        if (!res.ok) throw new FdlError("Iceberg REST HTTP " + res.status + " reading " + key);
        const text = await res.text();
        signal?.throwIfAborted();
        return text;
      },
      async size(key) {
        const res = await io.request(root + key, { method: "HEAD", signal });
        const size = res.headers.get("content-length");
        if (!res.ok || !size || !/^\d+$/.test(size)) throw new FdlError("Missing manifest size");
        return Number(size);
      },
      async range(key, offset, length) {
        const res = await io.request(root + key, {
          signal,
          headers: { Range: `bytes=${offset}-${offset + length - 1}` },
        });
        if (res.status !== 200 && res.status !== 206)
          throw new FdlError("HTTP " + res.status + " reading manifest");
        const body = await res.arrayBuffer();
        signal?.throwIfAborted();
        if (res.status === 200) return body.slice(offset, offset + length);
        const range = res.headers.get("content-range");
        const end = offset + body.byteLength;
        const expected = `bytes ${offset}-${end - 1}/`;
        const total = range === null ? undefined : Number(range.slice(expected.length));
        if (
          body.byteLength > length ||
          (range !== null && !range.startsWith(expected)) ||
          (total !== undefined &&
            (!Number.isSafeInteger(total) ||
              total < end ||
              (body.byteLength < length && total !== end)))
        )
          throw new FdlError("Invalid manifest range");
        return body;
      },
    });
    const shared = new Set<string>();
    let pinned = false;
    return {
      async load(table: string) {
        const entry = await load(
          table,
          signal,
          store && !sawShared ? (path) => store.text(path.slice(root.length)) : undefined,
        );
        if (entry.shared) {
          sawShared = true;
          shared.add(entry.shared + "snap-1.avro");
          shared.add(entry.shared + "data.avro");
        } else pinned = true;
        return entry.metadata;
      },
      async reader(path: string, length?: number) {
        signal?.throwIfAborted();
        const url = new URL(path);
        if (!url.pathname.endsWith(".avro")) {
          if (
            url.href.startsWith(root + "catalog/shared/") ||
            (shared.size &&
              !pinned &&
              (!url.pathname.endsWith(".parquet") || url.href.startsWith(root + "catalog/")))
          )
            throw new FdlError("Unexpected shared Iceberg object");
          return io.reader(path, length, signal);
        }
        if (
          !(
            shared.has(path) ||
            (pinned && url.href.startsWith(root + "catalog/" + commit + "/"))
          ) ||
          url.search ||
          url.hash ||
          /%(?:25|2f|5c)/i.test(url.pathname)
        )
          throw new FdlError("Iceberg manifest outside pinned commit");
        if (!store) return io.reader(path, length, signal);
        const key = url.href.slice(root.length);
        const size = length ?? (await store.size(key));
        signal?.throwIfAborted();
        if (size === null || !Number.isSafeInteger(size) || size < 0)
          throw new FdlError("invalid Iceberg size");
        return {
          byteLength: size,
          async slice(start: number, end = size) {
            signal?.throwIfAborted();
            if (
              !Number.isSafeInteger(start) ||
              !Number.isSafeInteger(end) ||
              start < 0 ||
              end < start ||
              end > size
            )
              throw new FdlError("invalid Iceberg range");
            if (start === end) return new ArrayBuffer(0);
            const bytes = await store.range(key, start, end - start);
            signal?.throwIfAborted();
            if (bytes.byteLength !== end - start) throw new FdlError("inconsistent manifest size");
            return bytes;
          },
        };
      },
    };
  }
  return { commit, catalogUrl, session };
}

/** Load table metadata and pass this read-only resolver to Icebird. */
export async function icebergResolver(url: string, options: RequestOptions & RangeOptions = {}) {
  const catalog = await openCatalog(url, { prefetchMetadata: true, ...options });
  return catalog.session(options.signal);
}
