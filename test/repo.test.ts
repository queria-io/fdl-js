import { describe, expect, it, vi } from "vitest";
import { fileStore } from "../src/node.js";
import {
  FdlError,
  defaultBranch,
  open,
  readVersion,
  openRef,
  viewNames,
  viewOf,
  resolve,
  tableFiles,
  tableNames,
} from "../src/repo.js";
import type { Store } from "../src/store.js";

const inMemory = (objects: Record<string, string>): Store => ({
  text: async (key) => objects[key] ?? null,
  size: async () => null,
  range: async () => new ArrayBuffer(0),
});

const store = fileStore(new URL("./fixture/repo/", import.meta.url).pathname);

// The fixture (test/make-fixture.sh) has two versions; main holds the second
const versions = async () => {
  const head = await resolve(store);
  const { record } = await readVersion(store, head);
  return { first: record.parents[0]!, second: head };
};

describe("resolve", () => {
  it("follows HEAD, full and short names to the same version", async () => {
    const head = await resolve(store);
    expect(await resolve(store, "refs/heads/main")).toBe(head);
    expect(await resolve(store, "main")).toBe(head);
    expect(await resolve(store, head)).toBe(head);
  });

  it("refuses a ref that is not there", async () => {
    await expect(resolve(store, "nope")).rejects.toThrow(FdlError);
  });

  it("reads refs/heads/main for HEAD when the dataset has no HEAD", async () => {
    const id = "019a0000-0000-7000-8000-000000000001";
    const memory = inMemory({ "refs/heads/main": `${id}\n` });
    expect(await resolve(memory)).toBe(id);
  });

  it("refuses HEAD that names a branch that is not there", async () => {
    const memory = inMemory({
      HEAD: "ref: refs/heads/stable\n",
      "refs/heads/main": "019a0000-0000-7000-8000-000000000001\n",
    });
    await expect(resolve(memory)).rejects.toThrow(FdlError);
  });
});

describe("defaultBranch", () => {
  it("is the branch HEAD names", async () => {
    expect(await defaultBranch(inMemory({ HEAD: "ref: refs/heads/stable\n" }))).toBe(
      "refs/heads/stable",
    );
  });

  it("is refs/heads/main when the dataset has no HEAD", async () => {
    expect(await defaultBranch(inMemory({}))).toBe("refs/heads/main");
  });

  it("refuses HEAD that names no branch", async () => {
    await expect(defaultBranch(inMemory({ HEAD: "ref: refs/tags/first\n" }))).rejects.toThrow(
      FdlError,
    );
    await expect(
      defaultBranch(inMemory({ HEAD: "019a0000-0000-7000-8000-000000000001\n" })),
    ).rejects.toThrow(FdlError);
  });
});

describe("open", () => {
  it("lists the tables of the version main holds", async () => {
    const version = await open(store);
    expect(version.record.seq).toBe(2);
    expect(tableNames(version).sort()).toEqual([
      "geo.town",
      "main.empty",
      "main.gone",
      "main.nested",
      "main.renamed",
    ]);
  });

  it("gives data file keys under tables/", async () => {
    const files = tableFiles(await open(store), "geo.town")!;
    expect(files).toHaveLength(1);
    expect(files[0]!.key).toMatch(/^tables\/geo\/town\/ducklake-.*\.parquet$/);
    expect(files[0]!.rows).toBe(10000);
    expect(await store.size(files[0]!.key)).toBe(files[0]!.bytes);
  });

  it("returns undefined for a missing table and [] for an empty one", async () => {
    const version = await open(store);
    expect(tableFiles(version, "main.none")).toBeUndefined();
    expect(tableFiles(version, "main.empty")).toEqual([]);
  });

  it("gives each data file its delete file and the table's columns", async () => {
    const version = await open(store);
    const [gone] = tableFiles(version, "main.gone")!;
    expect(gone!.deletes).toMatchObject({ rows: 3 });
    expect(gone!.deletes!.key).toMatch(/^tables\/main\/gone\/ducklake-.*-delete\.parquet$/);
    expect(gone!.columns!.map((c) => [c.id, c.name])).toEqual([[1, "i"]]);
    const renamed = tableFiles(version, "main.renamed")!;
    expect(renamed[0]!.columns!.map((c) => c.name)).toEqual(["b", "c"]);
  });
});

/** The fixture with some keys replaced */
const patched = (over: Record<string, string | null>): Store => ({
  ...store,
  text: async (key) => (key in over ? over[key]! : store.text(key)),
});

describe("readVersion", () => {
  it("refuses an expired version", async () => {
    const { second } = await versions();
    const s = patched({ [`versions/${second}/expired.json`]: '{"reason":"retention"}' });
    await expect(readVersion(s, second)).rejects.toThrow(/past retention/);
  });

  it("refuses an unknown major version", async () => {
    const s = patched({ "fdl.json": '{"fdl":"1.0"}' });
    await expect(open(s)).rejects.toThrow(/unknown/);
  });

  it("refuses a version without tables.json", async () => {
    const { second } = await versions();
    await expect(
      readVersion(patched({ [`versions/${second}/tables.json`]: null }), second),
    ).rejects.toThrow(/no tables.json/);
  });

  it("refuses a path that leaves the dataset", async () => {
    const { second } = await versions();
    const list = { tables: { "main.t": { files: [{ path: "../x.parquet", rows: 1, bytes: 1 }] } } };
    const version = await readVersion(
      patched({ [`versions/${second}/tables.json`]: JSON.stringify(list) }),
      second,
    );
    expect(() => tableFiles(version, "main.t")).toThrow(/outside/);
  });

  it("refuses a path that leaves the dataset percent-encoded", async () => {
    const { second } = await versions();
    const list = {
      tables: { "main.t": { files: [{ path: "%2e%2e/%2E%2e/x.parquet", rows: 1, bytes: 1 }] } },
    };
    const version = await readVersion(
      patched({ [`versions/${second}/tables.json`]: JSON.stringify(list) }),
      second,
    );
    expect(() => tableFiles(version, "main.t")).toThrow(/outside/);
  });
});

describe("views", () => {
  const view = {
    sql: "SELECT lg_code, count(*) AS towns FROM geo.town GROUP BY lg_code",
    columns: [
      { name: "lg_code", type: "VARCHAR" },
      { name: "towns", type: "BIGINT" },
    ],
  };

  it("lists the views of tables.json with their SQL and columns", async () => {
    const version = await open(store);
    const listed = { ...version, files: { ...version.files, views: { "main.town_count": view } } };
    expect(viewNames(listed)).toEqual(["main.town_count"]);
    expect(viewOf(listed, "main.town_count")).toEqual(view);
    expect(viewOf(listed, "main.none")).toBeUndefined();
    expect(viewOf(listed, "constructor")).toBeUndefined();
    expect(viewOf(listed, "__proto__")).toBeUndefined();
    expect(tableFiles(listed, "constructor")).toBeUndefined();
  });

  it("gives no views when tables.json lists none", async () => {
    const version = await open(store);
    expect(viewNames({ ...version, files: { tables: {} } })).toEqual([]);
  });
});

describe("tables.json", () => {
  // The second version with its tables.json replaced
  const withTables = async (list: object) => {
    const { second } = await versions();
    return readVersion(
      patched({ [`versions/${second}/tables.json`]: JSON.stringify(list) }),
      second,
    );
  };
  const list = {
    tables: {
      "geo.town": {
        files: [{ path: "geo/town/a.parquet", rows: 1, bytes: 1 }],
        primary_key: ["n"],
        assets: ["image"],
      },
      "main.raw": { files: [], profile: false },
    },
    views: { "main.town_count": { sql: "SELECT 1 AS n", profile: false } },
    dependencies: {
      census: {
        url: "https://example.org/census/",
        version: "01a20000-0000-7000-8000-000000000000",
      },
    },
  };

  it("reads tables.json with its declarations, views and dependencies", async () => {
    const version = await withTables(list);
    expect(tableNames(version).sort()).toEqual(["geo.town", "main.raw"]);
    expect(version.files.tables["geo.town"]).toMatchObject({
      primary_key: ["n"],
      assets: ["image"],
    });
    expect(version.files.tables["main.raw"]!.profile).toBe(false);
    expect(viewOf(version, "main.town_count")).toEqual({ sql: "SELECT 1 AS n", profile: false });
    expect(version.files.dependencies).toEqual(list.dependencies);
  });

  it("reads tables.json at its fixed name, whatever path the record gives", async () => {
    const { second } = await versions();
    const dir = `versions/${second}/`;
    const record = JSON.parse((await store.text(dir + "version.json"))!);
    const read = await readVersion(store, second);
    for (const tables of [
      { path: "../x.json", bytes: 0, sha256: "" },
      { bytes: 0, sha256: "" },
    ]) {
      const other = { ...record, tables };
      const s = patched({ [dir + "version.json"]: JSON.stringify(other) });
      expect((await readVersion(s, second)).files).toEqual(read.files);
    }
  });
});

describe("openRef", () => {
  // The fixture with refs/heads/main moved by the test, counting the keys read
  const moving = async () => {
    const { first, second } = await versions();
    let main: string | null = `${first}\n`;
    const reads: string[] = [];
    const moved: Store = {
      ...store,
      text: async (key) => {
        reads.push(key);
        return key === "refs/heads/main" ? main : store.text(key);
      },
    };
    return { first, second, reads, moved, move: (to: string | null) => (main = to) };
  };

  it("keeps the version until refresh, and reads only the ref when it has not moved", async () => {
    const { first, reads, moved } = await moving();
    const main = openRef(moved, "refs/heads/main");
    expect((await main.current()).record.id).toBe(first);
    reads.length = 0;
    await main.refresh();
    expect((await main.current()).record.id).toBe(first);
    expect(reads).toEqual(["refs/heads/main"]);
  });

  it("reads the version the ref moved to", async () => {
    const { second, moved, move } = await moving();
    const main = openRef(moved, "refs/heads/main");
    await main.current();
    move(`${second}\n`);
    expect((await main.current()).record.seq).toBe(1);
    await main.refresh();
    expect((await main.current()).record.id).toBe(second);
  });

  it("keeps the last version when a refresh fails, and runs one refresh at a time", async () => {
    const { first, moved, move } = await moving();
    const main = openRef(moved, "refs/heads/main");
    await main.current();
    move(null);
    const a = main.refresh();
    await expect(main.refresh()).resolves.toBeUndefined();
    await expect(a).rejects.toThrow(FdlError);
    expect((await main.current()).record.id).toBe(first);
  });

  it("does not hand a read in flight to another caller", async () => {
    const { first, moved } = await moving();
    // The first caller's read never settles, as when its request on Workers has ended
    let hang = true;
    const stuck: Store = {
      ...moved,
      text: (key) => (hang ? new Promise(() => {}) : moved.text(key)),
    };
    const main = openRef(stuck, "refs/heads/main");
    const never = main.current();
    hang = false;
    expect((await main.current()).record.id).toBe(first);
    expect(never).toBeInstanceOf(Promise);
  });

  it("starts a refresh again when the running one has not ended for over a minute", async () => {
    const { second, moved, move } = await moving();
    const main = openRef(moved, "refs/heads/main");
    await main.current();
    let hang = true;
    const now = Date.now();
    vi.spyOn(Date, "now").mockReturnValue(now);
    const stuck = moved.text;
    moved.text = (key) => (hang ? new Promise(() => {}) : stuck(key));
    const never = main.refresh();
    hang = false;
    move(`${second}\n`);
    await main.refresh();
    expect((await main.current()).record.id).not.toBe(second);
    vi.spyOn(Date, "now").mockReturnValue(now + 60_001);
    await main.refresh();
    expect((await main.current()).record.id).toBe(second);
    expect(never).toBeInstanceOf(Promise);
    vi.restoreAllMocks();
  });

  it("reads again after the first read fails", async () => {
    const { first, moved, move } = await moving();
    move(null);
    const main = openRef(moved, "refs/heads/main");
    await expect(main.current()).rejects.toThrow(FdlError);
    move(`${first}\n`);
    expect((await main.current()).record.id).toBe(first);
  });
});

describe("paths a dataset names", () => {
  const listing = (path: string) => ({
    config: { fdl: "0.1" },
    files: { tables: { "main.t": { files: [{ path, rows: 1, bytes: 1 }] } } },
  });

  it.each([
    "a/.\t./.\t./x.parquet",
    "a/.\n./x.parquet",
    "x.parquet?sig=1",
    "x.parquet#frag",
    "a/%2F../x.parquet",
    "a\\..\\x.parquet",
    "a//x.parquet",
    "./x.parquet",
    "/x.parquet",
    "https://elsewhere.example/x.parquet",
  ])("refuses %j", (path) => {
    expect(() => tableFiles(listing(path) as never, "main.t")).toThrow(/outside/);
  });

  it("keeps a path with partitions and other characters", () => {
    const [file] = tableFiles(
      listing("main/人口/year=2024/ducklake-a b.parquet") as never,
      "main.t",
    )!;
    expect(file!.key).toBe("tables/main/人口/year=2024/ducklake-a b.parquet");
  });

  it("refuses a ref that a URL would move elsewhere", async () => {
    await expect(resolve(store, "refs/heads/.\t./.\t./x")).rejects.toThrow(/no ref/);
  });

  it("refuses a version ID that is not one", async () => {
    await expect(readVersion(store, "../../x")).rejects.toThrow(FdlError);
  });
});
