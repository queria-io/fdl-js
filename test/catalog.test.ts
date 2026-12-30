import { describe, expect, it } from "vitest";
import { listTables, loadTable } from "../src/catalog.js";
import { FdlError } from "../src/repo.js";
import type { Store } from "../src/store.js";

const commit = "01a2aabb-b258-7595-afda-163a1d067910";
const base = `rest/${commit}/v1/`;
const table = "namespaces/main/tables/town";
const body =
  '{"metadata":{"location":"https://example.org/lake/","format-version":3,"current-schema-id":0,"schemas":[{"schema-id":0,"fields":[]}],"current-snapshot-id":9007199254740993}}';

const catalog = (files: Record<string, string>) => {
  const keys: string[] = [];
  const store: Store = {
    text: async (key) => {
      keys.push(key);
      if (!key.startsWith(base)) throw new Error("unexpected read outside the fixed REST catalog");
      return files[key.slice(base.length)] ?? null;
    },
    size: async () => {
      throw new Error("unexpected size");
    },
    range: async () => {
      throw new Error("unexpected range");
    },
  };
  return { store, keys };
};

describe("static REST responses", () => {
  it("loads a pinned table including an exact snapshot id with two reads", async () => {
    const { store, keys } = catalog({ config: "{}", [table]: body });
    const metadata = await loadTable(store, commit, "town");
    expect(metadata?.["current-snapshot-id"]).toBe(9007199254740993n);
    expect(keys).toEqual([base + "config", base + table]);
  });

  it("uses the routing prefix and honors overrides", async () => {
    const { store, keys } = catalog({
      config: JSON.stringify({ defaults: { prefix: "old" }, overrides: { prefix: "tenant/one" } }),
      ["tenant/one/" + table]: body,
    });
    expect(await loadTable(store, commit, "main.town")).toBeDefined();
    expect(keys[1]).toBe(base + "tenant/one/" + table);
  });

  it("distinguishes a missing table from a missing or malformed catalog", async () => {
    expect(await loadTable(catalog({ config: "{}" }).store, commit, "town")).toBeUndefined();
    for (const files of [
      {},
      { config: "{" },
      { config: "{}", [table]: "{}" },
      { config: "{}", [table]: '{"metadata":{}}' },
    ]) {
      await expect(
        loadTable(catalog(files as Record<string, string>).store, commit, "town"),
      ).rejects.toThrow(FdlError);
    }
  });

  it("rejects unsafe path components before fetching them", async () => {
    const { store, keys } = catalog({ config: '{"defaults":{"prefix":"%2e%2e"}}' });
    for (const name of ["a/b", "a.b.c", "../test", "%2e%2e", "main.", "a?b", "a#b", "a\\b"])
      await expect(loadTable(store, commit, name)).rejects.toThrow(FdlError);
    await expect(loadTable(store, "../" + commit, "town")).rejects.toThrow(FdlError);
    expect(keys).toEqual([]);
    await expect(loadTable(store, commit, "town")).rejects.toThrow(FdlError);
    expect(keys).toEqual([base + "config"]);
  });

  it.each(["", "/index.html"])("lists namespaces and tables with suffix %s", async (suffix) => {
    const { store } = catalog({
      config: "{}",
      ["namespaces" + suffix]: '{"namespaces":[["main"],["_geo2"]]}',
      ["namespaces/main/tables" + suffix]: '{"identifiers":[{"namespace":["main"],"name":"town"}]}',
      ["namespaces/_geo2/tables" + suffix]: '{"identifiers":[]}',
    });
    expect(await listTables(store, commit)).toEqual(["main.town"]);
  });

  it("rejects incomplete and inconsistent listings", async () => {
    const listings: Record<string, string>[] = [
      {},
      { namespaces: '{"namespaces":[["main","nested"]]}' },
      { namespaces: '{"namespaces":[["../outside"]]}' },
      { namespaces: '{"namespaces":[],"next-page-token":"2"}' },
      {
        namespaces: '{"namespaces":[["main"]]}',
        "namespaces/main/tables": '{"identifiers":[{"namespace":["other"],"name":"town"}]}',
      },
    ];
    for (const files of listings)
      await expect(listTables(catalog({ config: "{}", ...files }).store, commit)).rejects.toThrow(
        FdlError,
      );
  });
});
