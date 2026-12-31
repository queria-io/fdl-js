import assert from "node:assert/strict";
import { test } from "node:test";
import { readFile, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import {
  InventoryLimitError,
  resolveTableFiles,
  open,
  readTable,
  rowCount,
  tableFiles,
  tableNames,
} from "../dist/index.js";
import { fileStore, mirror } from "../dist/node.js";

const root = fileURLToPath(new URL("../../../test/v2/fixture/", import.meta.url));
const store = fileStore(root);
const { resources } = JSON.parse(await store.text("datapackage.json"));
const latest = resources.at(-1);
const commit = latest["fdl:commit"];
const manifest = JSON.parse(await store.text(latest.path));
const sales = async (s, v) => (await readTable(s, v, "sales")).map((r) => r.id);
test("two pinned versions with position deletes, empty and omitted tables", async () => {
  const first = await open(store, "1.0.0", ["sales", "blank"]);
  const second = await open(store, "^1");
  assert.equal(second.commit, commit);
  assert.equal(rowCount(first, "blank"), 0);
  assert.equal(rowCount(first, "sales"), 5);
  assert.equal(rowCount(second, "sales"), 4);
  assert.deepEqual(await sales(store, first), [1, 3, 4, 5, 6]);
  assert.deepEqual(await sales(store, second), [3, 4, 5, 6]);
  assert.throws(() => tableFiles(first, "shops"), /not loaded/);
  assert.equal(tableFiles(first, "missing"), undefined);
  assert.deepEqual(tableNames(second), ["main.blank", "main.sales", "main.shops"]);
});
test("legacy descriptor can be pinned without a release list; withdrawal wins", async () => {
  const path = "commits/" + commit + ".json";
  const legacy = {
    ...manifest,
    resources: [
      { name: "sample", "fdl:files": [{ path: "tables/a.parquet", bytes: 123, rows: 3 }] },
    ],
  };
  const local = { ...store, text: async (k) => (k === path ? JSON.stringify(legacy) : null) };
  assert.equal(rowCount(await open(local, commit), "sample"), 3);
  const withdrawn = {
    ...local,
    text: async (k) =>
      k === "datapackage.json"
        ? JSON.stringify({ resources: [{ ...latest, path, "fdl:withdrawn": "removed" }] })
        : local.text(k),
  };
  await assert.rejects(open(withdrawn, commit), /withdrawn/);
});
test("missing, corrupt and cross-commit metadata never mean an empty table", async () => {
  await assert.rejects(
    open({ ...store, text: async (k) => (k === latest.path ? "{}" : store.text(k)) }),
    /checksum/,
  );
  await assert.rejects(
    open({ ...store, text: async (k) => (k.endsWith("/blank") ? null : store.text(k)) }),
    /Missing catalog/,
  );
  await assert.rejects(
    open({
      ...store,
      text: async (k) =>
        k.endsWith("/sales")
          ? (await store.text(k)).replaceAll(commit, resources[0]["fdl:commit"])
          : store.text(k),
    }),
  );
  await assert.rejects(
    open({
      ...store,
      range: async (k, a, n) => (k.endsWith(".puffin") ? new ArrayBuffer(n) : store.range(k, a, n)),
    }),
  );
});
test("a local mirror reads deleted rows correctly with no source access and commits its list last", async (t) => {
  const folder = await mkdtemp(join(tmpdir(), "files-"));
  t.after(() => rm(folder, { recursive: true, force: true }));
  const base = "https://example.org/sample/";
  let lists = 0,
    broken = true;
  const fetch = async (input, init) => {
    const key = new URL(input).href.slice(base.length);
    if (key === "datapackage.json") lists++;
    if (broken && key.endsWith(".parquet")) return new Response(null, { status: 404 });
    const bytes = await readFile(join(root, key));
    return new Response(init.method === "HEAD" ? null : bytes, {
      headers: { "content-length": String(bytes.length) },
    });
  };
  const copy = fileStore(folder);
  await assert.rejects(mirror(base, folder, { fetch, intervalMs: 0 }));
  assert.equal(await copy.text("datapackage.json"), null);
  broken = false;
  await mirror(base, folder, { fetch, intervalMs: 0 });
  assert.equal(lists, 2);
  assert.deepEqual(await sales(copy, await open(copy)), [3, 4, 5, 6]);
  assert.equal(await copy.text(latest.path), await store.text(latest.path));
});

test("resolve one pinned table with a deletion budget before reading vectors", async () => {
  const descriptor = await open(store, "latest", []);
  const reads = [];
  const restricted = {
    ...store,
    text: async (key) => {
      assert.notEqual(key, "datapackage.json");
      return store.text(key);
    },
    range: async (key, start, length) => {
      reads.push(key);
      return store.range(key, start, length);
    },
  };
  await assert.rejects(
    resolveTableFiles(restricted, descriptor, "sales", { maxDeletedRows: 0 }),
    InventoryLimitError,
  );
  assert.ok(!reads.some((key) => key.endsWith(".puffin")));
  const active = await resolveTableFiles(restricted, descriptor, "sales", { maxDeletedRows: 2 });
  assert.deepEqual(active, tableFiles(await open(store), "sales"));
});
