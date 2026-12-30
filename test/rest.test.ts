import { describe, expect, it } from "vitest";
import { fileStore } from "../src/node.js";
import {
  open,
  openCatalog,
  readTable,
  rowCount,
  tableFiles,
  tableNames,
  type Store,
} from "../src/index.js";

const files = fileStore(new URL("./fixture/rest-repo/", import.meta.url).pathname);
const latest = await open(files);
const root = "https://example.org/lake/";

describe("static REST only", () => {
  it("reads a pinned table without either package document, with authentication scoped to the store", async () => {
    const keys: string[] = [];
    const version = openCatalog(root + "rest/" + latest.commit + "/", {
      headers: { Authorization: "Bearer test" },
      fetch: async (input, init) => {
        const url = String(input);
        expect(url.startsWith(root)).toBe(true);
        expect(new Headers(init?.headers).get("Authorization")).toBe("Bearer test");
        const key = url.slice(root.length);
        keys.push(key);
        if (!/^(rest|catalog|tables)\//.test(key)) throw Error("unexpected package access");
        if (init?.method === "HEAD")
          return new Response(null, {
            headers: { "content-length": String(await files.size(key)) },
          });
        const m = /bytes=(\d+)-(\d+)/.exec(new Headers(init?.headers).get("range") ?? "");
        if (m)
          return new Response(
            await files.range(key, Number(m[1]), Number(m[2]) - Number(m[1]) + 1),
            { status: 206 },
          );
        const text = await files.text(key);
        return new Response(text, { status: text === null ? 404 : 200 });
      },
    });
    expect((await readTable(version.store, version, "gone")).map((r) => r.i)).toEqual([
      5n,
      6n,
      7n,
      8n,
      9n,
    ]);
    expect(keys[0]).toBe("rest/" + latest.commit + "/v1/config");
    expect(keys.some((k) => k.endsWith(".avro"))).toBe(true);
    expect(keys.some((k) => k.endsWith(".puffin"))).toBe(true);
  });
  it("needs only the version list for SemVer, even when the description is inaccessible", async () => {
    const keys: string[] = [];
    const store: Store = {
      ...files,
      text: async (key) => {
        keys.push(key);
        if (key !== "datapackage.json" && !key.startsWith("rest/"))
          throw Error("description blocked");
        return files.text(key);
      },
    };
    const version = await open(store, "^2");
    expect(keys).toEqual(["datapackage.json"]);
    expect(await tableNames(version)).toContain("main.gone");
    expect(await rowCount(version, "gone")).toBe(5);
    expect(await readTable(store, version, "gone")).toHaveLength(5);
    expect(keys.filter((k) => k === "datapackage.json")).toHaveLength(1);
    await expect(version.describe()).rejects.toThrow("description blocked");
  });
  it("does not fall back to the available package on a missing catalog", async () => {
    const store = {
      ...files,
      text: (key: string) => (key.endsWith("/config") ? Promise.resolve(null) : files.text(key)),
    };
    const v = await open(store);
    expect((await v.describe()).resources.length).toBeGreaterThan(0);
    await expect(readTable(store, v, "gone")).rejects.toThrow("missing Iceberg REST");
  });
  it("rejects a snapshot pointing outside the store before any binary request", async () => {
    const store: Store = {
      ...files,
      text: async (key) => {
        const text = await files.text(key);
        return key.endsWith("/gone") && text
          ? text.replace(
              '"manifest-list":"https://example.org/',
              '"manifest-list":"https://outside.example/',
            )
          : text;
      },
      size: async () => {
        throw Error("unexpected size");
      },
      range: async () => {
        throw Error("unexpected range");
      },
    };
    await expect(tableFiles(await open(store), "gone")).rejects.toThrow("outside dataset");
  });
  it("rejects a floating endpoint and unsafe commit IDs", () => {
    for (const url of [
      root + "rest",
      root + "rest/latest",
      root + "rest/" + latest.commit + "?x=y",
    ])
      expect(() => openCatalog(url)).toThrow();
  });
});
