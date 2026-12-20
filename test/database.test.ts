import { describe, expect, it, vi } from "vitest";
import { NotFoundError, openDatabase, preloadStore, tableFiles } from "../src/index.js";
import { fileStore } from "../src/node.js";

const fixture = fileStore(new URL("./fixture/repo/", import.meta.url).pathname);
const root = "https://example.org/data/";

describe("openDatabase", () => {
  it("shares in-flight and finished reads within one version handle", async () => {
    const range = vi.fn(fixture.range);
    const db = await openDatabase({ ...fixture, range });
    expect(range).not.toHaveBeenCalled();
    const pending = db.table("main.gone");
    expect(db.table("main.gone")).toBe(pending);
    const tables = await db.tables(["main.gone", "main.empty", "main.gone"]);
    expect(tables["main.gone"]).toBe(await pending);
    expect(tables["main.gone"].map((row) => row.i)).toEqual([3n, 4n, 5n, 6n, 7n, 8n, 9n]);
    expect(tables["main.empty"]).toEqual([]);
    expect(range).toHaveBeenCalled();
    range.mockClear();
    expect(await db.table("main.gone")).toBe(tables["main.gone"]);
    expect(range).not.toHaveBeenCalled();
    const other = await openDatabase(fixture, db.version.record.id);
    expect(await other.table("main.gone")).not.toBe(tables["main.gone"]);
    await expect(db.tables(["main.absent"])).rejects.toThrow(/no table/);
  });

  it("keeps the same table separate across versions with different deletes", async () => {
    const current = await openDatabase(fixture);
    const previous = await openDatabase(fixture, "01a206ae-208d-782f-8b57-8d08036df1da");
    const [before, after] = await Promise.all([
      previous.table("main.gone"),
      current.table("main.gone"),
    ]);
    expect(before).toHaveLength(10);
    expect(after).toHaveLength(7);
    expect(await previous.table("main.gone")).toBe(before);
  });

  it("keeps pending I/O local to each request handle for the same version", async () => {
    const first = await openDatabase(fixture);
    const second = await openDatabase(fixture, first.version.record.id);
    const listing = first.table("main.gone");
    const search = second.table("main.gone");
    expect(search).not.toBe(listing);
    expect(await search).not.toBe(await listing);
    expect(await search).toEqual(await listing);
  });

  it("evicts a failed read so the next call retries", async () => {
    let offline = true;
    const db = await openDatabase({
      ...fixture,
      range: async (...args) => {
        if (offline) throw Error("offline");
        return fixture.range(...args);
      },
    });
    const empty = await db.table("main.empty");
    await Promise.all([
      expect(db.tables(["main.empty", "main.gone"])).rejects.toThrow(/offline/),
      expect(db.table("main.gone")).rejects.toThrow(/offline/),
    ]);
    expect(await db.table("main.empty")).toBe(empty);
    offline = false;
    expect(await db.table("main.gone")).toHaveLength(7);
  });
});

describe("preloadStore", () => {
  it("reads a snapshot including delete files without any further requests", async () => {
    const { version } = await openDatabase(fixture);
    const id = version.record.id;
    const paths = ["fdl.json", `versions/${id}/version.json`, `versions/${id}/tables.json`];
    for (const file of tableFiles(version, "main.gone") ?? []) {
      paths.push(file.key);
      if (file.deletes) paths.push(file.deletes.key);
    }
    let calls = 0;
    const store = await preloadStore(root, [...paths, "fdl.json"], {
      fetch: async (input, init) => {
        calls++;
        expect(init?.redirect).toBe("error");
        const key = String(input).slice(root.length);
        const size = await fixture.size(key);
        if (size === null) throw Error(key);
        return new Response(await fixture.range(key, 0, size));
      },
    });
    expect(calls).toBe(new Set(paths).size);
    const db = await openDatabase(store, id);
    expect(await db.table("main.gone")).toHaveLength(7);
    expect(calls).toBe(new Set(paths).size);
    expect(await store.size("absent")).toBeNull();
    expect(await store.text("absent")).toBeNull();
    await expect(store.range("absent", 0, 1)).rejects.toThrow(NotFoundError);
  });

  it("validates every path before fetching", async () => {
    const fetch = vi.fn(async () => new Response("ok"));
    for (const key of [
      "../file",
      "a/../b",
      "//other",
      "/data",
      "a?x",
      "a#x",
      "https://other",
      "a\\b",
      "",
    ]) {
      await expect(preloadStore(root, ["ok", key], { fetch })).rejects.toThrow(/invalid/);
    }
    await expect(preloadStore("file:///path/", ["ok"], { fetch })).rejects.toThrow();
    expect(fetch).not.toHaveBeenCalled();
  });

  it("rejects missing, partial and failed downloads", async () => {
    for (const status of [404, 206, 500]) {
      await expect(
        preloadStore(root, ["file"], { fetch: async () => new Response("x", { status }) }),
      ).rejects.toThrow();
    }
  });

  it("returns independent byte ranges", async () => {
    const store = await preloadStore(root, ["file"], { fetch: async () => new Response("abcd") });
    expect(await store.size("file")).toBe(4);
    const part = await store.range("file", 1, 2);
    expect(new TextDecoder().decode(part)).toBe("bc");
    new Uint8Array(part).fill(0);
    expect(await store.text("file")).toBe("abcd");
    for (const [start, length] of [
      [-1, 1],
      [3, 2],
      [1, -1],
      [0.5, 1],
    ]) {
      await expect(store.range("file", start, length)).rejects.toThrow(RangeError);
    }
  });
});
