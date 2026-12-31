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
  openParquet,
  readTable,
  rowCount,
  tableFiles,
  tableObjects,
  tableNames,
} from "@queria-io/fdl/files";
import { fileStore, mirror } from "@queria-io/fdl/mirror";

const root = fileURLToPath(new URL("../v2/fixture/", import.meta.url));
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
    /SHA-256 mismatch/,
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

test("legacy position deletes reject invalid rows instead of dropping or restoring data", async () => {
  // hyparquet-writer, uncompressed INT32 column "pos", no statistics.
  // The two values [1, 2] begin at byte 27. Reuse this two-row file as the data file.
  const data = Buffer.from(
    "UEFSMRUGFRQVFFwVBBUAFQQVABUEFQAAAAMDAQAAAAIAAAAVBBksSARyb290FQIAFQIlAhgDcG9zABYEGRwZHCYIHBUCGRUAGRgDcG9zFQAWBBY+Fj4mCAAAFj4WBDY+ACgJaHlwYXJxdWV0GRwcAAAATwAAAFBBUjE=",
    "base64",
  );
  const withNull = Buffer.from(
    "UEFSMRUGFQwVDFwVBBUCFQQVABUEFQAAAAMCAgAAABUEGSxIBHJvb3QVAgAVAiUCGANwb3MAFgQZHBkcJggcFQIZFQAZGANwb3MVABYEFjYWNiYIAAAWNhYENjYAKAloeXBhcnF1ZXQZHBwAAABPAAAAUEFSMQ==",
    "base64",
  );
  const positions = (first, second) => {
    const bytes = Buffer.from(data);
    bytes.writeInt32LE(first, 27);
    bytes.writeInt32LE(second, 31);
    return bytes;
  };
  const read = (bytes, count = 2, rows = 2) =>
    openParquet(
      {
        range: async (key, offset, length) =>
          Uint8Array.from((key === "data" ? data : bytes).subarray(offset, offset + length)).buffer,
      },
      {
        key: "data",
        rows,
        bytes: data.length,
        deletes: { key: "delete", bytes: bytes.length, rows: count },
      },
    );
  assert.deepEqual((await read(positions(1, 0))).deleted, new Set([1, 0]));
  for (const invalid of [withNull, positions(-1, 1), positions(0, 2), positions(1, 1)]) {
    await assert.rejects(read(invalid), /delete position/i);
  }
  await assert.rejects(read(positions(0, 1), 1), /delete count/i);
  await assert.rejects(read(positions(0, 2), 2, 3), /row count/i);
});

test("object listing stays metadata-only and cannot turn into an unfiltered scan", async () => {
  const v = await open(store, "latest", []);
  const metadata = {
    ...store,
    range: async (key, offset, length) => {
      assert.match(key, /\.avro$/);
      return store.range(key, offset, length);
    },
  };
  const entries = await tableObjects(metadata, v, "sales");
  assert.equal(entries.length, 2);
  assert.match(entries[0].key, /\.parquet$/);
  assert.match(entries[1].key, /\.puffin$/);
  for (const { key, bytes } of entries) assert.equal(bytes, await store.size(key));
  assert.deepEqual(await tableObjects(metadata, v, "blank"), []);
  assert.equal(await tableObjects(metadata, v, "missing"), undefined);
  assert.throws(() => tableFiles(v, "sales"), /not loaded/);
  const wrong = {
    ...metadata,
    text: async (key) => {
      const response = JSON.parse(await store.text(key));
      response["metadata-location"] = response["metadata-location"].replace(
        commit,
        resources[0]["fdl:commit"],
      );
      return JSON.stringify(response);
    },
  };
  await assert.rejects(tableObjects(wrong, v, "sales"), /Invalid Iceberg/);
});

test("a listed legacy descriptor uses the pinned path, hash and delete object", async () => {
  const path = "commits/" + commit + ".json";
  const body = JSON.stringify({
    ...manifest,
    resources: [
      {
        name: "sales",
        "fdl:files": [
          {
            path: "tables/a.parquet",
            bytes: 100,
            rows: 3,
            deletes: { path: "tables/d.parquet", bytes: 40, rows: 1 },
          },
        ],
      },
    ],
  });
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(body));
  const hash = "sha256:" + Buffer.from(digest).toString("hex");
  const listing = JSON.stringify({ resources: [{ ...latest, path, hash }] });
  const local = {
    text: async (k) => (k === "datapackage.json" ? listing : k === path ? body : null),
  };
  const v = await open(local);
  assert.deepEqual(await tableObjects(local, v, "sales"), [
    { key: "tables/a.parquet", bytes: 100 },
    { key: "tables/d.parquet", bytes: 40 },
  ]);
  assert.equal(rowCount(v, "sales"), 2);
  await assert.rejects(
    open({ text: async (k) => (k === path ? body + " " : local.text(k)) }),
    /SHA-256 mismatch/,
  );
});
