import type { Store } from "./store.js";
import type { OpenOptions } from "./parquet.js";

type Request = {
  start: number;
  end: number;
  resolve: (data: ArrayBuffer) => void;
  reject: (error: unknown) => void;
};

// Only combine slices requested together from one Parquet object.
export function rangeReader(
  store: Store,
  key: string,
  { maxGapBytes = 0, onRead }: OpenOptions & { maxGapBytes?: number },
) {
  const parquet = key.endsWith(".parquet");
  async function read(start: number, end: number) {
    const time = Date.now();
    const data = await store.range(key, start, end - start);
    if (parquet) onRead?.(data.byteLength, Date.now() - time);
    return data;
  }
  if (!parquet || !maxGapBytes) return read;
  const queue: Request[] = [];
  function flush() {
    const sorted = queue.splice(0).sort((a, b) => a.start - b.start);
    for (let i = 0; i < sorted.length;) {
      const first = i;
      const { start } = sorted[i];
      let end = sorted[i++].end;
      while (
        i < sorted.length &&
        sorted[i].start - end <= maxGapBytes &&
        sorted[i].end - start <= 8 * 1024 * 1024
      )
        end = Math.max(end, sorted[i++].end);
      const group = sorted.slice(first, i);
      read(start, end)
        .then((data) => {
          for (const r of group)
            r.resolve(group.length === 1 ? data : data.slice(r.start - start, r.end - start));
        })
        .catch((error) => {
          for (const r of group) r.reject(error);
        });
    }
  }
  return (start: number, end: number) =>
    new Promise<ArrayBuffer>((resolve, reject) => {
      if (!queue.length) queueMicrotask(flush);
      queue.push({ start, end, resolve, reject });
    });
}
