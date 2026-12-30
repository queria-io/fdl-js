import { describe, expect, it } from "vitest";
import { fileStore } from "../src/node.js";
import {
  compressors,
  type Condition,
  memoryFooterCache,
  openParquet,
  readRows,
  readWhere,
  rowRangesFor,
} from "../src/parquet.js";
import { FdlError, open, tableFiles } from "../src/repo.js";

const store = fileStore(new URL("./fixture/rest-repo/", import.meta.url).pathname);
const town = async () => (await tableFiles(await open(store), "geo.town"))![0]!;

type Town = { local_government_code: string; n: bigint; name: string };

describe("openParquet", () => {
  it("reads a footer in one read", async () => {
    const reads: number[] = [];
    const parquet = await openParquet(store, await town(), {
      onRead: (bytes) => reads.push(bytes),
    });
    expect(reads).toHaveLength(1);
    expect(parquet.metadata.row_groups).toHaveLength(5);
  });

  it("reads a footer longer than the first read in two", async () => {
    // A footer of 100,000 bytes: the file's own, padded with zeros after its metadata
    const file = await town();
    const whole = await store.range(file.key, 0, file.bytes);
    const footerLength = new DataView(whole).getUint32(file.bytes - 8, true);
    const footer = whole.slice(-8 - footerLength);
    const padded = new Uint8Array(100_008);
    padded.set(new Uint8Array(footer.slice(0, -8)));
    new DataView(padded.buffer).setUint32(100_000, 100_000, true);
    padded.set(new TextEncoder().encode("PAR1"), 100_004);
    const reads: number[] = [];
    const long = {
      ...store,
      range: async (_: string, offset: number, length: number) =>
        padded.buffer.slice(offset - 4, offset - 4 + length),
    };
    const parquet = await openParquet(
      long,
      { ...file, bytes: 100_012 },
      { onRead: (bytes) => reads.push(bytes) },
    );
    expect(reads).toEqual([65_536, 100_008]);
    expect(parquet.metadata.row_groups).toHaveLength(5);
  });

  it("refuses what is not a Parquet file", async () => {
    const other = {
      ...store,
      range: async (_: string, __: number, n: number) => new ArrayBuffer(n),
    };
    await expect(openParquet(other, await town())).rejects.toThrow(/not a Parquet file/);
  });

  it("reads nothing when the footer is cached", async () => {
    const cache = memoryFooterCache();
    await openParquet(store, await town(), { cache });
    const reads: number[] = [];
    await openParquet(store, await town(), { cache, onRead: (bytes) => reads.push(bytes) });
    expect(reads).toHaveLength(0);
  });

  it("keeps the footers of two stores apart in one cache", async () => {
    const cache = memoryFooterCache();
    const elsewhere = { ...store, id: "elsewhere" };
    await openParquet(elsewhere, await town(), { cache });
    const reads: number[] = [];
    await openParquet(store, await town(), { cache, onRead: (bytes) => reads.push(bytes) });
    expect(reads).toHaveLength(1);
  });

  it("reads the file when the cache holds what is not its footer", async () => {
    const file = await town();
    const keys: string[] = [];
    const cache = {
      get: async (key: string) => (keys.push(key), new ArrayBuffer(16)),
      put: async () => {},
    };
    const parquet = await openParquet(store, file, { cache });
    expect(parquet.metadata.row_groups).toHaveLength(5);
    expect(keys[0]).toContain(file.key);
  });
});

describe("compressors", () => {
  // A zstd frame whose header says it holds 1.9 GB
  const frame = () => {
    const size = 1_900_000_000;
    const bytes = [0x28, 0xb5, 0x2f, 0xfd, 0b11100000];
    for (let i = 0; i < 8; i++) bytes.push(Math.floor(size / 2 ** (8 * i)) % 256);
    const block = 1 | (1 << 1) | (1 << 3);
    bytes.push(block & 0xff, (block >> 8) & 0xff, (block >> 16) & 0xff, 0x41);
    return new Uint8Array(bytes);
  };

  it("decompresses no more than the size the page gives", () => {
    expect(compressors.ZSTD!(frame(), 64).length).toBeLessThanOrEqual(64);
  });

  it("refuses a page that says it holds too much", () => {
    expect(() => compressors.ZSTD!(frame(), 2 ** 31)).toThrow(FdlError);
  });
});

describe("reading rows", () => {
  it("picks the row groups that can hold a value", async () => {
    const { metadata } = await openParquet(store, await town());
    // 2,048 rows a group, 1,000 rows a code: 000003 is in the second group only
    expect(rowRangesFor(metadata, "local_government_code", "000003")).toEqual([
      { rowStart: 2048, rowEnd: 4096 },
    ]);
    // 000002 sits on the border of the first two, which are merged
    expect(rowRangesFor(metadata, "local_government_code", "000002")).toEqual([
      { rowStart: 0, rowEnd: 4096 },
    ]);
    expect(rowRangesFor(metadata, "local_government_code", "999999")).toEqual([]);
  });

  it("reads the rows of one value", async () => {
    const parquet = await openParquet(store, await town());
    const rows = await readWhere<Town>(parquet, "local_government_code", "000003", ["name"]);
    expect(rows).toHaveLength(1000);
    expect(rows[0]).toEqual({ local_government_code: "000003", name: "town 3000" });
  });

  it("matches integers given as numbers", async () => {
    const parquet = await openParquet(store, await town());
    expect(await readWhere<Town>(parquet, "n", 42)).toEqual([
      { local_government_code: "000000", n: 42n, name: "town 42" },
    ]);
  });

  it("finds nothing, without throwing, for a fraction on an integer column", async () => {
    const parquet = await openParquet(store, await town());
    expect(await readWhere<Town>(parquet, "n", 42.5)).toEqual([]);
  });

  it("compares strings in UTF-8 byte order, as Parquet statistics do", () => {
    // U+FF21 sorts before U+1F600 in UTF-8, after it in UTF-16
    const group = (min: string, max: string) => ({
      num_rows: 10n,
      columns: [{ meta_data: { statistics: { min_value: min, max_value: max } } }],
    });
    const metadata = {
      schema: [{ name: "root" }, { name: "s" }],
      row_groups: [group("\uFF21", "\u{1F600}")],
    } as unknown as Parameters<typeof rowRangesFor>[0];
    expect(rowRangesFor(metadata, "s", "\uFF21")).toEqual([{ rowStart: 0, rowEnd: 10 }]);
    expect(rowRangesFor(metadata, "s", "\uFF22")).toEqual([{ rowStart: 0, rowEnd: 10 }]);
    expect(rowRangesFor(metadata, "s", "\u{1F601}")).toEqual([]);
  });

  it("skips columns the file lacks", async () => {
    const parquet = await openParquet(store, await town());
    const rows = await readRows(parquet, {
      rowStart: 0,
      rowEnd: 2,
      columns: ["name", "added_later"],
    });
    expect(rows).toEqual([{ name: "town 0" }, { name: "town 1" }]);
  });
});

describe("tables changed after their files were written", () => {
  const read = async (table: string, rev?: string) => {
    const version = await open(store, rev);
    const files = await Promise.all(
      (await tableFiles(version, table))!.map((f) => openParquet(store, f)),
    );
    return (await Promise.all(files.map((f) => readRows(f)))).flat();
  };

  it("leaves out deleted rows", async () => {
    const rows = await read("main.gone");
    expect(rows.map((r) => r.i)).toEqual([5n, 6n, 7n, 8n, 9n]);
  });

  it("reads a renamed column under its new name and fills a column added later", async () => {
    const rows = await read("main.renamed");
    expect(rows).toHaveLength(13);
    expect(rows[0]).toEqual({ b: 0n, c: null });
    expect(rows.at(-1)).toEqual({ b: 12n, c: "x" });
    expect(rows.filter((r) => r.b === 12n)).toHaveLength(1);
  });

  it("reads a range with the deleted positions of that range", async () => {
    const [file] = (await tableFiles(await open(store), "main.gone"))!;
    const parquet = await openParquet(store, file!);
    expect(await readRows(parquet, { rowStart: 2, rowEnd: 7, columns: ["i"] })).toEqual([
      { i: 5n },
      { i: 6n },
    ]);
  });

  it("finds rows by a renamed column", async () => {
    const version = await open(store);
    const [first] = (await tableFiles(version, "main.renamed"))!;
    const parquet = await openParquet(store, first!);
    expect(await readWhere(parquet, "b", 4)).toEqual([{ b: 4n, c: null }]);
    expect(await readWhere(parquet, "c", "x")).toEqual([]);
    expect(await readWhere(parquet, "c", 1)).toEqual([]);
  });

  it("reads a range past the end of a file that lacks every column asked for", async () => {
    const [first] = (await tableFiles(await open(store), "main.renamed"))!;
    const parquet = await openParquet(store, first!);
    expect(await readRows(parquet, { rowStart: 5, rowEnd: 100, columns: ["c"] })).toHaveLength(5);
    expect(await readRows(parquet, { rowStart: 50, columns: ["c"] })).toEqual([]);
  });

  it("reads renamed and added fields inside structs, lists and maps", async () => {
    const rows = await read("main.nested");
    expect(rows.map(({ id, s, l, m }) => ({ id, s, l, m }))).toEqual([
      { id: 1, s: { a2: 1, b: "x", c: null }, l: [{ p2: 1 }], m: { k: { q2: 2 } } },
      { id: 2, s: { a2: 3, b: "y", c: 4 }, l: [{ p2: 5 }], m: { j: { q2: 6 } } },
    ]);
  });

  it("reads a long column as bigint, also from files written when it was narrower", async () => {
    expect(await read("main.widened")).toEqual([
      { a: 1n, u: 4294967295n },
      { a: 2n, u: 3n },
    ]);
  });
});

describe("conditions", () => {
  // 5 row groups of 2,048 rows. kind is a or z in every group, and b to f in one group each, in that order
  const kinds = async (reads?: number[]) => {
    const key = "kinds.parquet";
    const fixture = fileStore(new URL("./fixture/", import.meta.url).pathname);
    const bytes = await fixture.size(key);
    return openParquet(
      fixture,
      { key, rows: 10_240, bytes: bytes! },
      {
        onRead: (b) => reads?.push(b),
      },
    );
  };
  type Kind = { n: bigint; kind: string; addr: string };
  const ns = (rows: Kind[]) => rows.map((r) => Number(r.n));

  it("reads a range from the row groups that can hold it", async () => {
    const { metadata } = await kinds();
    expect(rowRangesFor(metadata, "n", { gte: 2048, lt: 4096 })).toEqual([
      { rowStart: 2048, rowEnd: 4096 },
    ]);
    expect(rowRangesFor(metadata, "n", { gt: 10_239 })).toEqual([]);
    const rows = await readWhere<Kind>(await kinds(), "n", { gte: 4000, lte: 4100 }, ["kind"]);
    expect(ns(rows)).toEqual(Array.from({ length: 101 }, (_, i) => 4000 + i));
  });

  it("reads the values of IN", async () => {
    const parquet = await kinds();
    expect(rowRangesFor(parquet.metadata, "n", { in: [1, 9000] })).toEqual([
      { rowStart: 0, rowEnd: 2048 },
      { rowStart: 8192, rowEnd: 10_240 },
    ]);
    expect(ns(await readWhere<Kind>(parquet, "n", { in: [1, 9000n, 20_000] }))).toEqual([1, 9000]);
  });

  it("reads a prefix, comparing in code point order", async () => {
    const parquet = await kinds();
    // 大 < 東 < 神 in code point order
    expect(rowRangesFor(parquet.metadata, "addr", { prefix: "東京都" })).toEqual([
      { rowStart: 4096, rowEnd: 8192 },
    ]);
    expect(rowRangesFor(parquet.metadata, "addr", { prefix: "東京都0" })).toEqual([
      { rowStart: 4096, rowEnd: 8192 },
    ]);
    expect(rowRangesFor(parquet.metadata, "addr", { prefix: "京都" })).toEqual([]);
    const rows = await readWhere<Kind>(parquet, "addr", { prefix: "東京都0410" });
    expect(rows.map((r) => r.addr)).toEqual(Array.from({ length: 10 }, (_, i) => `東京都0410${i}`));
  });

  it("skips the row groups whose bloom filter lacks every value", async () => {
    const reads: number[] = [];
    const parquet = await kinds(reads);
    // min/max (a to z) keep every group
    expect(rowRangesFor(parquet.metadata, "kind", "c")).toHaveLength(1);
    expect(rowRangesFor(parquet.metadata, "kind", "c")[0]).toEqual({ rowStart: 0, rowEnd: 10_240 });
    reads.length = 0;
    const rows = await readWhere<Kind>(parquet, "kind", "c", ["n"]);
    expect(rows.length).toBeGreaterThan(0);
    expect(rows.every((r) => Number(r.n) >= 2048 && Number(r.n) < 4096)).toBe(true);
    // The five bloom filters in one read, then the one row group
    expect(reads[0]).toBe(5 * 47);
    const bf = ns(await readWhere<Kind>(parquet, "kind", { in: ["b", "f"] }, ["n"]));
    expect(new Set(bf.map((n) => Math.floor(n / 2048)))).toEqual(new Set([0, 4]));
  });

  it("reads nothing of the data when no bloom filter holds the value", async () => {
    const reads: number[] = [];
    const parquet = await kinds(reads);
    reads.length = 0;
    expect(await readWhere(parquet, "kind", "y")).toEqual([]);
    expect(reads).toEqual([5 * 47]);
  });

  it("rejects a condition that mixes or misspells its keys", async () => {
    const parquet = await kinds();
    const bad = [{ in: ["a"], gte: "b" }, { prefix: "a", lt: "b" }, { eq: "a" }, ["a"], null];
    for (const c of bad)
      await expect(readWhere(parquet, "kind", c as unknown as Condition)).rejects.toThrow(
        /condition/,
      );
  });
});

describe("decimalAsString", () => {
  const dir = fileStore(new URL("./fixture/", import.meta.url).pathname);
  const file = async () => {
    const key = "decimal.parquet";
    const bytes = await dir.size(key);
    if (!bytes) throw new Error("missing decimal fixture");
    return { key, bytes, rows: 3 };
  };

  it("keeps the scale and sign of integer and byte decimals without changing other reads", async () => {
    const parquet = await openParquet(dir, await file());
    const [exact, ordinary] = await Promise.all([
      readRows(parquet, { decimalAsString: true }),
      readRows(parquet),
    ]);
    expect(exact).toEqual([
      {
        amount: "90071992547409.93",
        tax: "-0.01",
        balance: "-999999999999999999999999999999.99999999",
        details: { amount: ["0.00", null, "1.20"] },
        counts: { a: "10" },
      },
      { amount: null, tax: null, balance: null, details: undefined, counts: undefined },
      {
        amount: "-90071992547409.93",
        tax: "0.10",
        balance: "0.00000001",
        details: { amount: ["-0.01"] },
        counts: { b: "-12" },
      },
    ]);
    expect(ordinary[0]?.amount).toBeTypeOf("number");
    expect((await readRows(parquet))[0]?.amount).toEqual(ordinary[0]?.amount);
  });

  it("converts physical decimals inside a slice before applying field names", async () => {
    const parquet = await openParquet(dir, {
      ...(await file()),
      columns: [
        { id: 0, name: "cost", type: "decimal(18,2)" },
        { id: 1, name: "tax", type: "decimal(9,2)" },
        {
          id: 3,
          name: "details",
          type: "struct",
          children: [
            {
              id: 4,
              name: "values",
              type: "list",
              children: [{ id: 5, name: "element", type: "decimal(9,2)" }],
            },
          ],
        },
        { id: 9, name: "added", type: "decimal(9,2)" },
      ],
    });
    parquet.deleted = new Set([1]);
    expect(
      await readRows(parquet, {
        decimalAsString: true,
        rowStart: 1,
        rowEnd: 3,
        columns: ["cost", "details", "added"],
      }),
    ).toEqual([{ cost: "-90071992547409.93", details: { values: ["-0.01"] }, added: null }]);
  });
});
