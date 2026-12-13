import { describe, expect, it } from "vitest";
import { fileStore } from "../src/node.js";
import {
  ExpiredError,
  type FileList,
  diffVersions,
  readDiff,
  readVersion,
  recordedDiff,
} from "../src/index.js";
import type { Store } from "../src/store.js";

const fixture = fileStore(new URL("./fixture/repo/", import.meta.url).pathname);
const first = "01a206ae-208d-782f-8b57-8d08036df1da";
const second = "01a206ae-2eac-7320-a8e3-9ad547aa02cc";

const inMemory = (objects: Record<string, string>): Store => ({
  text: async (key) => objects[key] ?? null,
  size: async () => null,
  range: async () => new ArrayBuffer(0),
});

const col = (id: number, name: string, type: string) => ({ id, name, type, nullable: true });
const file = (path: string, rows: number) => ({ path, rows, bytes: 1 });

describe("diffVersions", () => {
  it("compares the fixture's versions, a rename showing as a drop and an add", async () => {
    const [a, b] = await Promise.all([readVersion(fixture, first), readVersion(fixture, second)]);
    const diff = diffVersions(a.files, b.files);
    expect(diff.rows).toEqual([
      { table: "main.gone", from: 10, to: 7 },
      { table: "main.nested", from: 1, to: 2 },
      { table: "main.renamed", from: 10, to: 13 },
    ]);
    expect(diff.columns.filter((c) => c.table === "main.renamed")).toEqual([
      { table: "main.renamed", kind: "add_column", column: "b", breaking: false },
      { table: "main.renamed", kind: "add_column", column: "c", breaking: false },
      { table: "main.renamed", kind: "drop_column", column: "a", breaking: true },
    ]);
    expect(diff.data).toEqual(["main.gone", "main.nested", "main.renamed"]);
    expect(diffVersions(null, a.files).tables.added).toEqual(Object.keys(a.files.tables).sort());
  });

  it("finds type changes, files, declarations and dependencies", () => {
    const old: FileList = {
      tables: {
        "main.t": {
          files: [file("a.parquet", 5)],
          columns: [col(1, "n", "int32"), col(2, "x", "int64")],
        },
        "main.u": { files: [file("u.parquet", 1)], columns: [], primary_key: ["k"] },
        "main.gone": { files: [], columns: [] },
      },
      views: { "main.v": { sql: "select 1" } },
      dependencies: {
        census: { url: "https://example.com/census/", version: "a" },
        old: { url: "x" },
      },
    };
    const now: FileList = {
      tables: {
        "main.t": {
          files: [file("b.parquet", 5)],
          columns: [col(1, "n", "int64"), col(2, "x", "int32")],
        },
        "main.u": { files: [file("u.parquet", 1)], columns: [], primary_key: ["k", "j"] },
        "main.new": { files: [], columns: [] },
      },
      views: { "main.v": { sql: "select 2", profile: false } },
      dependencies: { census: { url: "https://example.com/census/", version: "b" } },
    };
    expect(diffVersions(old, now)).toEqual({
      tables: { added: ["main.new"], dropped: ["main.gone"] },
      rows: [],
      columns: [
        {
          table: "main.t",
          kind: "change_type",
          column: "n",
          from_type: "int32",
          to_type: "int64",
          breaking: false,
        },
        {
          table: "main.t",
          kind: "change_type",
          column: "x",
          from_type: "int64",
          to_type: "int32",
          breaking: true,
        },
      ],
      data: ["main.t"],
      declarations: ["main.u", "main.v"],
      dependencies: ["census", "old"],
    });
  });
});

describe("recordedDiff", () => {
  it("reads a version's own diff, keeping unknown kinds and leaving out unknown keys", () => {
    const record = {
      diff: {
        tables: { added: ["main.a"] },
        columns: [{ table: "main.a", kind: "later", column: "c", breaking: true }],
        extra: 1,
      },
    } as never;
    expect(recordedDiff(record)).toEqual({
      tables: { added: ["main.a"], dropped: [] },
      rows: [],
      columns: [{ table: "main.a", kind: "later", column: "c", breaking: true }],
      data: [],
    });
    expect(recordedDiff({} as never)).toBeUndefined();
  });
});

describe("readDiff", () => {
  it("reads the recorded diff against the first parent, knowing renames", async () => {
    const diff = await readDiff(fixture);
    expect(diff.columns).toContainEqual({
      table: "main.renamed",
      kind: "rename_column",
      column: "b",
      from: "a",
      breaking: true,
    });
    expect(await readDiff(fixture, "main", first)).toEqual(diff);
  });

  it("compares tables.json against another version", async () => {
    const back = await readDiff(fixture, first, second);
    expect(back.rows).toContainEqual({ table: "main.gone", from: 7, to: 10 });
    expect((await readDiff(fixture, first)).tables.added).toContain("geo.town");
    expect((await readDiff(fixture, second, null)).tables.added).toContain("main.renamed");
  });

  it("reads an expired version's recorded diff, but compares no expired version", async () => {
    const a = "01a20000-0000-7000-8000-000000000001";
    const b = "01a20000-0000-7000-8000-000000000002";
    const record = (id: string, parents: string[], diff?: object) =>
      JSON.stringify({
        fdl: "0.1",
        id,
        seq: parents.length + 1,
        parents,
        created_at: "",
        author: { name: "x" },
        message: "",
        diff,
      });
    const store = inMemory({
      "fdl.json": '{"fdl":"0.1"}',
      "refs/heads/main": `${b}\n`,
      [`versions/${a}/version.json`]: record(a, []),
      [`versions/${a}/expired.json`]: "{}",
      [`versions/${b}/version.json`]: record(b, [a], {
        tables: { added: ["main.t"], dropped: [] },
      }),
      [`versions/${b}/expired.json`]: "{}",
    });
    expect((await readDiff(store)).tables.added).toEqual(["main.t"]);
    await expect(readDiff(store, "main", null)).rejects.toThrow(ExpiredError);
  });
});
