import { readFile } from "node:fs/promises";
import { expect, it, vi } from "vitest";
import { tokenizeSql } from "squirreling";
import { connect } from "../src/index.js";
import { qualifiedTableEdits } from "../src/qualified-tables.js";

const url = "https://example.org/lake/";

async function fixture(path: string, init?: RequestInit) {
  const data = await readFile(
    new URL("./fixture/rest-repo/" + path.slice(url.length), import.meta.url),
  );
  const headers = { "content-length": String(data.length) };
  if (init?.method === "HEAD") return new Response(null, { headers });
  const range = /bytes=(\d+)-(\d+)/.exec(new Headers(init?.headers).get("range") ?? "");
  const bytes = range ? data.subarray(+range[1], +range[2] + 1) : data;
  return new Response(Uint8Array.from(bytes), { status: range ? 206 : 200, headers });
}

it("routes separately quoted tables in a CTE and an unquoted JOIN across releases", async () => {
  const db = await connect({
    a: { url, fetch: fixture, version: "1.0.0" },
    b: { url, fetch: fixture, version: "2.0.1" },
  });
  const result = await db.query(`
    WITH ids AS (SELECT src."i" AS id FROM "a" . "main" /* source */ . "gone" AS src)
    SELECT x.id, 'FROM a.main.gone' AS label FROM ids x
    JOIN b.main.gone y ON x.id = y.i WHERE x.id < 7 ORDER BY x.id
  `);
  expect(await result.toArray()).toEqual([
    { id: 5n, label: "FROM a.main.gone" },
    { id: 6n, label: "FROM a.main.gone" },
  ]);
});

it("keeps alias checks and rejects ambiguous components before reading any table", async () => {
  const fetch = vi.fn(fixture);
  const db = await connect({ lake: { url, fetch } });
  fetch.mockClear();
  await expect(db.query('SELECT * FROM "Lake"."main"."gone"')).rejects.toThrow(
    /Unknown dataset alias/,
  );
  await expect(db.query('SELECT * FROM "lake.main"."other"."gone"')).rejects.toThrow(
    /embedded dots/,
  );
  expect(fetch).not.toHaveBeenCalled();
});

it("escapes quoted components and ignores existing names, comments and expressions", () => {
  const query = `SELECT a.b.c, 'FROM d.e.f' FROM "a.b.c" -- JOIN g.h.i
    JOIN "lake"."main"."a""b" AS src ON true`;
  expect(qualifiedTableEdits(tokenizeSql(query))).toEqual([
    { start: query.indexOf('"lake"'), end: query.indexOf(" AS src"), text: '"lake.main.a""b"' },
  ]);
});
