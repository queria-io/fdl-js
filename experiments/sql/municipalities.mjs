import assert from "node:assert/strict";
import { collect } from "icebird";
import { resolve } from "../../dist/index.js";
import { queryCatalogs } from "./src/catalogs.ts";

const root = "https://data.queria.io/datasets/queria/";
const [lg, addr] = await Promise.all([
  resolve(root + "lg_code/", { version: "1.2.0" }),
  resolve(root + "address_br/", { version: "1.3.0" }),
]);

const result = await queryCatalogs({
  catalogs: { lg: lg.catalogUrl, addr: addr.catalogUrl },
  query: `
    SELECT l.lg_code, p.prefecture
    FROM "lg.main.mart_lg_code" l
    JOIN "addr.addresses.prefectures" p ON l.pref_code = p.prefecture_code
    JOIN "addr.addresses.cities" c ON l.lg_code = c.local_government_code
  `,
});
const rows = await collect(result);
const unique = new Set(rows.map((r) => r.lg_code)).size;
const tokyo = rows.filter((r) => r.prefecture === "東京都").length;
assert.deepEqual([rows.length, unique, tokyo], [1918, 1918, 62]);
console.log({ rows: rows.length, unique, tokyo });
