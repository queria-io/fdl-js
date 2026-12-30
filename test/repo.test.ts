import { describe, expect, it } from "vitest";
import { fileStore } from "../src/node.js";
import { ExpiredError, FdlError, open, tableFiles, tableNames } from "../src/repo.js";
import { isImmutable, NotFoundError, type Store } from "../src/store.js";
import { readTable, rowCount } from "../src/table.js";

// The fixture (test/make-fixture.sh) has versions 1.0.0, 2.0.0 and 2.0.1
const store = fileStore(new URL("./fixture/repo/", import.meta.url).pathname);

type Json = Record<string, unknown>;

/** The store with the JSON at the keys given changed */
const edited = (edits: Partial<Record<string, (json: any) => unknown>>): Store => ({
  ...store,
  text: async (key) => {
    const text = await store.text(key);
    const edit = edits[key];
    return edit !== undefined && text !== null ? JSON.stringify(edit(JSON.parse(text))) : text;
  },
});

/** The store whose version list has the entry of a version changed */
const marked = (version: string, marks: Json): Store =>
  edited({
    "datapackage.json": (list) => ({
      ...list,
      resources: list.resources.map((v: Json) =>
        v["fdl:version"] === version ? { ...v, ...marks } : v,
      ),
    }),
  });

const numberOf = async (rev?: string, from = store) => (await open(from, rev)).number;

describe("open", () => {
  it("opens the latest version, a number, a range or a commit", async () => {
    expect(await numberOf()).toBe("2.0.1");
    expect(await numberOf("latest")).toBe("2.0.1");
    expect(await numberOf("2.0.0")).toBe("2.0.0");
    expect(await numberOf("^1")).toBe("1.0.0");
    expect(await numberOf("^2")).toBe("2.0.1");
    expect(await numberOf("^2.0.1")).toBe("2.0.1");
    const { commit } = await open(store, "1.0.0");
    expect(await numberOf(commit)).toBe("1.0.0");
  });

  it("compares versions as numbers, wherever they are in the list", async () => {
    const list = JSON.parse((await store.text("datapackage.json"))!);
    const [first, second] = list.resources;
    const resources = [
      { ...second, "fdl:version": "2.10.0" },
      { ...first, "fdl:version": "2.9.0" },
    ];
    const s = edited({ "datapackage.json": () => ({ ...list, resources }) });
    expect(await numberOf("latest", s)).toBe("2.10.0");
    expect(await numberOf("^2.9", s)).toBe("2.10.0");
  });

  it("gives when the commit was made and its manifest", async () => {
    const version = await open(store);
    expect(version.created).toBe(version.manifest.created);
    expect(version.manifest.name).toBe("lake");
    expect(version.manifest["fdl:commit"]).toBe(version.commit);
  });

  it("opens a commit that is not published, by its ID alone", async () => {
    const { commit } = await open(store);
    const s = {
      ...store,
      text: async (k: string) => (k === "datapackage.json" ? null : store.text(k)),
    };
    const version = await open(s, commit);
    expect(version.commit).toBe(commit);
    expect(version.number).toBeUndefined();
    await expect(open(s)).rejects.toThrow(NotFoundError);
  });

  it("refuses a version that is not there or not a version", async () => {
    for (const rev of ["3.0.0", "^3", "^2.1", "main", "2", "~2.0.0", ""])
      await expect(open(store, rev)).rejects.toThrow(FdlError);
    await expect(open(store, "019b76da-a800-7000-8000-000000000001")).rejects.toThrow(
      NotFoundError,
    );
  });

  it("names the version of the package that reads a dataset of FDL v1", async () => {
    const withV1 = (hidden: RegExp): Store => ({
      ...store,
      text: async (key) => (key === "fdl.json" ? "{}" : hidden.test(key) ? null : store.text(key)),
    });
    const id = "019b76da-a800-7000-8000-000000000001";
    for (const rev of ["latest", "^1", id])
      await expect(open(withV1(/./), rev)).rejects.toThrow("@queria-io/fdl@0.32");
    await expect(open(withV1(/^$/), id)).rejects.toThrow(NotFoundError);
  });

  it("refuses a version whose data was deleted, by number and by commit", async () => {
    const { commit } = await open(store, "2.0.0");
    const expired = marked("2.0.0", { "fdl:expired": "2026-12-25T00:00:00Z" });
    const withdrawn = marked("2.0.0", { "fdl:withdrawn": "published by mistake" });
    for (const rev of ["2.0.0", commit]) {
      await expect(open(expired, rev)).rejects.toThrow(ExpiredError);
      await expect(open(withdrawn, rev)).rejects.toThrow(/published by mistake/);
    }
  });

  it("leaves deleted versions out of a range", async () => {
    const s = marked("2.0.1", { "fdl:expired": "2026-12-25T00:00:00Z" });
    expect(await numberOf("^2", s)).toBe("2.0.0");
    await expect(open(marked("1.0.0", { "fdl:withdrawn": "why" }), "^1")).rejects.toThrow(
      ExpiredError,
    );
  });

  it("refuses a manifest that was withdrawn, is another commit's or is of another FDL", async () => {
    const { commit } = await open(store);
    const s = (edit: (json: Json) => unknown) => edited({ [`commits/${commit}.json`]: edit });
    await expect(open(s(() => ({ "fdl:withdrawn": "why", "fdl:deleted": [] })))).rejects.toThrow(
      ExpiredError,
    );
    await expect(
      open(s((m) => ({ ...m, "fdl:commit": "019b76da-a800-7000-8000-000000000001" }))),
    ).rejects.toThrow(/holds commit/);
    await expect(
      open(s((m) => ({ ...m, $schema: "https://fdl.queria.io/profiles/3/datapackage.json" }))),
    ).rejects.toThrow(/unknown to this reader/);
  });
});

/**
 * The fixture as FDL 2.0 publishes it, for the versions given: each manifest at the root, under its
 * schema, with path on the tables that have no delete file. The others stay as the previews wrote them
 */
const republished = (...versions: string[]): Store => {
  const toList = (list: any) => ({
    ...list,
    $schema: "https://fdl.queria.io/schemas/v2/catalog.json",
    id: "01a2aabb-a98b-70a8-b2e5-e80ac623b508",
    resources: list.resources.map((v: Json) =>
      versions.includes(v["fdl:version"] as string)
        ? { ...v, path: `datapackage-${v["fdl:commit"]}.json`, mediatype: "application/json" }
        : v,
    ),
  });
  const toManifest = ({ "fdl:id": id, ...manifest }: any) => ({
    ...manifest,
    $schema: "https://fdl.queria.io/schemas/v2/manifest.json",
    id,
    resources: manifest.resources.map((r: any) =>
      r["fdl:files"].some((f: Json) => f["deletes"])
        ? r
        : { ...r, path: r["fdl:files"].map((f: Json) => f["path"]) },
    ),
  });
  const moved = async () => {
    const list = JSON.parse((await store.text("datapackage.json"))!);
    return list.resources
      .filter((v: Json) => versions.includes(v["fdl:version"] as string))
      .map((v: Json) => v["fdl:commit"]);
  };
  return {
    ...store,
    text: async (key) => {
      const root = /^datapackage-(.+)\.json$/.exec(key)?.[1];
      const commit = root ?? /^commits\/(.+)\.json$/.exec(key)?.[1];
      if (commit !== undefined && (await moved()).includes(commit) !== (root !== undefined))
        return null;
      const text = await store.text(root ? `commits/${root}.json` : key);
      if (text === null) return null;
      return key === "datapackage.json"
        ? JSON.stringify(toList(JSON.parse(text)))
        : root
          ? JSON.stringify(toManifest(JSON.parse(text)))
          : text;
    },
  };
};

describe("the manifests of FDL 2.0", () => {
  const all = ["1.0.0", "2.0.0", "2.0.1"];

  it("reads the same tables as from the manifests of the previews", async () => {
    const now = republished(...all);
    const [before, after] = await Promise.all([open(store), open(now)]);
    expect(after.manifest.$schema).toBe("https://fdl.queria.io/schemas/v2/manifest.json");
    expect(after.manifest.id).toBe(before.manifest["fdl:id"]);
    expect(tableNames(after)).toEqual(tableNames(before));
    for (const table of tableNames(before)) {
      expect(tableFiles(after, table)).toEqual(tableFiles(before, table));
      expect(rowCount(after, table)).toBe(rowCount(before, table));
      expect(await readTable(now, after, table)).toEqual(await readTable(store, before, table));
    }
  });

  it("follows the path in the list where versions of both are in one dataset", async () => {
    const s = republished("2.0.1");
    for (const rev of all) {
      const { commit, number } = await open(s, rev);
      expect(number).toBe(rev);
      expect(await numberOf(commit, s)).toBe(rev);
    }
  });

  it("opens a commit that is not published from the root", async () => {
    const { commit } = await open(store);
    const s = republished(...all);
    const unlisted = {
      ...s,
      text: async (k: string) => (k === "datapackage.json" ? null : s.text(k)),
    };
    const version = await open(unlisted, commit);
    expect([version.commit, version.number]).toEqual([commit, undefined]);
  });

  it("leaves out a withdrawn version whose entry has only its path and reason", async () => {
    const s = marked("2.0.1", {
      hash: undefined,
      created: undefined,
      "fdl:published": undefined,
      "fdl:catalog": undefined,
      "fdl:withdrawn": "published by mistake",
    });
    expect(await numberOf("latest", s)).toBe("2.0.0");
    await expect(open(s, "2.0.1")).rejects.toThrow(ExpiredError);
  });

  it("does not let a cache keep a manifest for good", () => {
    const id = "01a2aabb-bf2e-73e4-93a0-800eebcb6af8";
    for (const key of ["datapackage.json", `datapackage-${id}.json`, `commits/${id}.json`])
      expect(isImmutable(key)).toBe(false);
    for (const key of ["tables/main/t/f.parquet", "assets/x"]) expect(isImmutable(key)).toBe(true);
  });
});

describe("tableFiles", () => {
  it("lists the tables, without the documents", async () => {
    const version = await open(store);
    version.manifest.resources.push({ name: "README.md", path: "assets/x" });
    expect(tableNames(version).sort()).toEqual([
      "geo.town",
      "main.empty",
      "main.gone",
      "main.nested",
      "main.renamed",
      "main.widened",
    ]);
    expect(tableFiles(version, "README.md")).toBeUndefined();
  });

  it("finds a table in main by either name, whichever one the manifest has", async () => {
    const version = await open(store);
    const files = tableFiles(version, "main.renamed");
    version.manifest.resources.find((r) => r.name === "main.renamed")!.name = "renamed";
    expect(tableNames(version)).toContain("main.renamed");
    expect(tableFiles(version, "main.renamed")).toEqual(files);
    expect(tableFiles(version, "renamed")).toEqual(files);
  });

  it("returns undefined for a missing table and [] for an empty one", async () => {
    const version = await open(store);
    expect(tableFiles(version, "main.nope")).toBeUndefined();
    expect(tableFiles(version, "main.empty")).toEqual([]);
  });

  it("knows a table by its type, and refuses to list files that the manifest leaves out", async () => {
    const version = await open(store);
    const resources = version.manifest.resources.map((r) =>
      r.name === "geo.town" ? { name: r.name, schema: r.schema, type: "table" } : r,
    );
    const bare = { ...version, manifest: { ...version.manifest, resources } };
    expect(tableNames(bare)).toEqual(tableNames(version));
    expect(() => tableFiles(bare, "geo.town")).toThrow(/does not list the files of geo.town/);
  });

  it("knows a table without a type by its files", async () => {
    const version = await open(store);
    const resources = version.manifest.resources.map(({ type: _type, ...r }) => r);
    const untyped = { ...version, manifest: { ...version.manifest, resources } };
    expect(tableNames(untyped)).toEqual(tableNames(version));
    expect(tableFiles(untyped, "geo.town")).toEqual(tableFiles(version, "geo.town"));
  });

  it("gives each data file its delete file and the table's columns", async () => {
    const version = await open(store);
    const [gone] = tableFiles(version, "main.gone")!;
    expect(gone).toMatchObject({ rows: 10, deletes: { rows: 5 } });
    expect(gone!.key).toMatch(/^tables\/main\/gone\/.*\.parquet$/);
    const [nested] = tableFiles(version, "main.nested")!;
    expect(nested!.columns!.map((c) => [c.name, c.type])).toEqual([
      ["id", "int"],
      ["s", "struct"],
      ["l", "list"],
      ["m", "map"],
    ]);
  });

  it("refuses a path that leaves the dataset", async () => {
    for (const path of ["../x", "/x", "a//b", "a/%2e%2e/b", "a/.\t./b", "a?b", "a#b", "a%2fb"]) {
      const version = await open(store);
      const town = version.manifest.resources.find((r) => r.name === "geo.town")!;
      town["fdl:files"]![0]!.path = path;
      expect(() => tableFiles(version, "geo.town")).toThrow(FdlError);
      const listed = marked("2.0.1", { path });
      await expect(open(listed)).rejects.toThrow(FdlError);
    }
  });

  it("keeps a path with partitions and other characters", async () => {
    const path = "tables/a/key=1/name=%E6%9D%B1 x/f.parquet";
    const version = await open(store);
    version.manifest.resources.find((r) => r.name === "geo.town")!["fdl:files"]![0]!.path = path;
    expect(tableFiles(version, "geo.town")![0]!.key).toBe(path);
  });
});
