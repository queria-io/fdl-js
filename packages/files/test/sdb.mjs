import assert from "node:assert/strict";
import { test } from "node:test";
import { readFile } from "node:fs/promises";
import { fdlSource } from "@queria-io/fdl-files/sdb";

test("SDB attaches the selected REST catalog once and describes only requested tables", async (t) => {
  const fixture = new URL("../../../test/v2/fixture/", import.meta.url);
  const root = "https://example.org/sample/";
  const reads = [];
  t.mock.method(globalThis, "fetch", async (url) => {
    assert.ok(String(url).startsWith(root));
    const key = String(url).slice(root.length);
    reads.push(key);
    return new Response(await readFile(new URL(key, fixture)));
  });
  const statements = [];
  const db = {
    async run(sql) {
      statements.push(sql);
    },
    async runAndReadAll() {
      return {
        getRows: () => [
          ["sales", "BASE TABLE"],
          ["shops", "VIEW"],
          ["extra", "VIEW"],
        ],
      };
    },
  };
  const fdl = fdlSource(async (_, relation) => [relation]);
  assert.throws(() => fdl(root, { schema: "unsafe'" }), /Invalid identifier/);
  const { version, tables } = await fdl(root.slice(0, -1), { version: "1.0.0" }).snapshot({
    db,
    table: "sales",
    requested: ["shops"],
  });
  assert.equal(version, "01a2c9e9-c0f9-76b3-a17b-e9c68eb37c54");
  assert.deepEqual(reads, ["datapackage.json", "datapackage-" + version + ".json"]);
  assert.ok(statements[1].includes("ENDPOINT '" + root + "rest/" + version + "'"));
  assert.deepEqual(Object.keys(tables), ["sales", "shops"]);
  assert.equal(tables.sales.stored, true);
  assert.equal(tables.shops.stored, false);
  assert.deepEqual(tables.sales.schema, ['sdb_source."main"."sales"']);
});
