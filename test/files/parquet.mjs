import assert from "node:assert/strict";
import { test } from "node:test";
import { gunzipSync } from "node:zlib";
import {
  memoryFooterCache,
  openParquet,
  readRows,
  readWhere,
  rowRangesFor,
} from "@queria-io/fdl/files";

// DuckDB, ZSTD, FIELD_IDS 'auto'. Two 2048-row groups with identical min/max (0,10).
// Rows i%1024=1 are 0, i%1024=2 are 10; other values are 5 then 8 respectively.
const bytes = gunzipSync(
  Buffer.from(
    "H4sIAAAAAAAC/6WSz0rDQBDGv2xjiG2F9jAhgYBLaUOUUBuxWMHDVnrsofQBtH9SaPEftLTn4Elv4s0X8GYPgm/iU3j0rjipCkVEEAdm2Z35+H07y7bq7ZB0smmzSQYB8B+3XmW2C6zgI9KcBLoRtB9QLFlskPGpu7oHhqJexEUW9VW8ZSCQat/qlz8jzX8hlesCX8nRkbxk0vGCp0QByCUVG1xRxW9yE0rmWGnGOgM1hQL0XGfRuIZUkoQTVGGvRdP+cdQ7mvSHg9MuCZAowRajqFSoAlasnMBxPbgsJ91JGpS1Ymk9C+tO85qe6dp6Mp2tJze0YBnL53weTsDTIgGDNwLWk6BDVjIglp7JFPxi8KJ5c+3PFg+pJYu5lnj4foMHbRzI2WA8GZ2fydl2uVIOpd+bjk4iWYt2a2G4M9irbDiL51vXgBZ/lXd0PnsALwIAAA==",
    "base64",
  ),
);
const data = {
  key: "sample",
  bytes: bytes.length,
  rows: 4096,
  deleted: new Set([2048, 2050]),
  columns: [
    { id: 0, name: "renamed", type: "long" },
    { id: 1, name: "added", type: "int" },
  ],
};
function store(reads) {
  return {
    range: async (_, start, n) => {
      reads.push([start, n]);
      return new Uint8Array(bytes.subarray(start, start + n)).buffer;
    },
  };
}
test("Bloom reads are grouped and pruning preserves absolute delete positions", async () => {
  const reads = [];
  const file = await openParquet(store(reads), data);
  assert.deepEqual(rowRangesFor(file.metadata, "id", 8), [{ rowStart: 0, rowEnd: 4096 }]);
  reads.length = 0;
  const rows = await readWhere(file, "renamed", { in: [8, 7] });
  assert.equal(rows.length, 2043);
  assert.ok(rows.every((r) => r.renamed === 8n && r.added === null));
  assert.deepEqual(reads[0], [170, 94]);
  assert.equal(reads.length, 2);
});
test("cached and uncached schema projections agree for a range across groups", async () => {
  const reads = [],
    source = store(reads),
    cache = memoryFooterCache();
  for (const options of [{}, { cache }, { cache }]) {
    const file = await openParquet(source, data, options);
    assert.deepEqual(await readRows(file, { rowStart: 2047, rowEnd: 2051, columns: ["renamed"] }), [
      { renamed: 5n },
      { renamed: 0n },
    ]);
  }
  assert.equal(reads.filter(([start]) => start === 0).length, 2);
});
