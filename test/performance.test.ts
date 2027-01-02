import { readFile } from "node:fs/promises";
import { expect, it } from "vitest";
import { connect } from "../src/index.js";

const root = "https://example.org/lake/";

it("bounds requests and response bytes for repeated and changed filters", async () => {
  const reads: { parquet: boolean; bytes: number }[] = [];
  const db = await connect(root, {
    async fetch(url, init = {}) {
      expect(url.startsWith(root)).toBe(true);
      const data = await readFile(
        new URL("./fixture/precise/" + url.slice(root.length), import.meta.url),
      );
      const parquet = url.endsWith(".parquet");
      if (init.method === "HEAD") {
        reads.push({ parquet, bytes: 0 });
        return new Response(null, { headers: { "content-length": String(data.length) } });
      }
      const range = /^bytes=(\d+)-(\d+)$/.exec(new Headers(init.headers).get("range") ?? "");
      if (parquet) expect(range).toBeTruthy();
      const body = range ? data.subarray(Number(range[1]), Number(range[2]) + 1) : data;
      reads.push({ parquet, bytes: body.length });
      return new Response(Uint8Array.from(body), { status: range ? 206 : 200 });
    },
  });

  async function query(id: number) {
    const result = await db.query(`SELECT id FROM "main.precise" WHERE amount > 0 AND id = ${id}`);
    expect(await result.toArray()).toEqual([{ id: BigInt(id) }]);
    const requests = reads.splice(0);
    return {
      count: requests.length,
      bytes: requests.reduce((sum, read) => sum + read.bytes, 0),
      parquet: requests.filter((read) => read.parquet).length,
    };
  }

  // The cold budget includes one verified description in addition to table discovery.
  const descriptionBytes = 4_331;
  expect(reads[1]).toEqual({ parquet: false, bytes: descriptionBytes });
  const cold = await query(7);
  expect(cold.parquet).toBe(1);
  expect(cold.count).toBeLessThanOrEqual(9 + 1);
  expect(cold.bytes).toBeLessThanOrEqual(41_012 + descriptionBytes);

  const cached = { count: 0, bytes: 0, parquet: 0 };
  // The first whole-file range also covers subsequent column reads.
  expect(await query(7)).toEqual(cached);
  expect(await query(9)).toEqual(cached);
  // The fixture splits at id 1500. Only the second data file is missing.
  const changed = await query(2501);
  expect(changed.count).toBe(1);
  expect(changed.parquet).toBe(1);
  expect(changed.bytes).toBeLessThanOrEqual(25_822);
  expect(await query(2501)).toEqual(cached);
  expect(await query(7)).toEqual(cached);
});
