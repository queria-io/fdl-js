import { parquetScan as scan, type AsyncBuffer, type ParquetScanOptions } from "hyparquet";
import { bloomEligibleColumns } from "hyparquet/src/bloom.js";

type Span = { start: number; end: number };
const gapLimit = 32 * 1024;
const spanLimit = 2 * 1024 * 1024;

// Pay at most two extra bytes per useful byte. Keep the cap cumulative
// so a series of small gaps cannot grow into a large speculative read.
export function mergeRanges(chunks: Span[]) {
  const merged: Span[] = [];
  let useful = 0;
  for (const { start, end } of chunks.toSorted((a, b) => a.start - b.start)) {
    const last = merged.at(-1);
    const size = end - start;
    if (
      last &&
      start >= last.end &&
      start - last.end <= gapLimit &&
      end - last.start <= Math.min(spanLimit, 3 * (useful + size))
    ) {
      last.end = end;
      useful += size;
    } else {
      merged.push({ start, end });
      useful = size;
    }
  }
  return merged;
}

export function lazyRanges(file: AsyncBuffer, spans: Span[]): AsyncBuffer {
  const pending = new Map<Span, Promise<ArrayBuffer>>();
  return {
    byteLength: file.byteLength,
    async slice(start, end = file.byteLength) {
      let lo = 0,
        hi = spans.length;
      while (lo < hi) {
        const mid = Math.floor((lo + hi) / 2);
        if (spans[mid].start <= start) lo = mid + 1;
        else hi = mid;
      }
      const span = spans[lo - 1];
      if (
        !span ||
        span.end - span.start > spanLimit ||
        end > span.end ||
        end <= start ||
        (span.start === start && span.end === end)
      )
        return file.slice(start, end);
      let bytes = pending.get(span);
      if (!bytes) {
        bytes = Promise.resolve(file.slice(span.start, span.end));
        pending.set(span, bytes);
        // Bound references retained here separately from Icebird's own cache.
        if (pending.size > 4) {
          const oldest = pending.keys().next();
          if (!oldest.done) pending.delete(oldest.value);
        }
      }
      return (await bytes).slice(start - span.start, end - span.start);
    },
  };
}

export function planScan(options: ParquetScanOptions): ParquetScanOptions {
  const { metadata, columns, pruningFilter, file } = options;
  if (!metadata || !columns || !pruningFilter || file.byteLength <= 512 * 1024) return options;
  const eligible = bloomEligibleColumns(pruningFilter);
  if (!eligible.size) return options;
  const wanted = new Set(columns);
  const spans: Span[] = [];
  const groups = metadata.row_groups.map((group) => {
    const chunks: Span[] = [];
    let sparse = false;
    const physical = group.columns.map((chunk) => {
      const meta = chunk.meta_data;
      if (!meta) {
        sparse = true;
        return chunk;
      }
      const [name] = meta.path_in_schema;
      if (wanted.has(name)) {
        const start = Number(meta.dictionary_page_offset ?? meta.data_page_offset);
        chunks.push({ start, end: start + Number(meta.total_compressed_size) });
        if (chunk.offset_index_offset || meta.path_in_schema.length !== 1) sparse = true;
      }
      if (!eligible.has(name)) return chunk;
      // Low cardinality is a cost hint only. Keep min/max, page indexes,
      // positions and the original SQL predicate intact.
      const count = meta.statistics?.distinct_count;
      if (count === undefined || count <= 0n || count > 64n || count * 32n > group.num_rows) {
        sparse = true;
        return chunk;
      }
      // An absent optional Bloom index disables only the negative lookup.
      return {
        ...chunk,
        meta_data: { ...meta, bloom_filter_offset: undefined, bloom_filter_length: undefined },
      };
    });
    if (!sparse && chunks.length > 1) {
      const merged = mergeRanges(chunks);
      if (merged.length < chunks.length) spans.push(...merged);
    }
    return { ...group, columns: physical };
  });
  return {
    ...options,
    metadata: { ...metadata, row_groups: groups },
    file: spans.length
      ? lazyRanges(
          file,
          spans.sort((a, b) => a.start - b.start),
        )
      : file,
  };
}

export function parquetScan(options: ParquetScanOptions) {
  return scan(planScan(options));
}
