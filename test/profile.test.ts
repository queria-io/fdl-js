import { describe, expect, it } from "vitest";
import { ExpiredError, FdlError, profileKey, readProfile } from "../src/index.js";
import type { Store } from "../src/store.js";

const inMemory = (objects: Record<string, string>): Store => ({
  text: async (key) => objects[key] ?? null,
  size: async () => null,
  range: async () => new ArrayBuffer(0),
});

const id = "01a20000-0000-7000-8000-000000000001";
const old = "01a20000-0000-7000-8000-000000000002";
const towns = {
  rows: 2,
  columns: [{ name: "code", type: "varchar", null_count: 0 }],
  head: [{ code: "1" }],
};
const store = inMemory({
  "refs/heads/main": `${id}\n`,
  [`versions/${id}/profiles/main/towns.json`]: JSON.stringify(towns),
  [`versions/${id}/profiles/main/bad.json`]: "[]",
  [`versions/${old}/expired.json`]: "{}",
});

describe("profileKey", () => {
  it("splits schema.table at the first dot", () => {
    expect(profileKey(id, "main.towns")).toBe(`versions/${id}/profiles/main/towns.json`);
    expect(profileKey(id, "geo.town.v2")).toBe(`versions/${id}/profiles/geo/town.v2.json`);
  });

  it("has none for a name a path cannot hold", () => {
    for (const name of ["towns", ".towns", "main.", "main..", "main.a/b", "a/b.c"])
      expect(profileKey(id, name)).toBeNull();
  });
});

describe("readProfile", () => {
  it("reads a table's profile", async () => {
    expect(await readProfile(store, "main", "main.towns")).toEqual(towns);
    expect(await readProfile(store, id, "main.towns")).toEqual(towns);
  });

  it("is null for a table without one", async () => {
    expect(await readProfile(store, "main", "main.other")).toBeNull();
    expect(await readProfile(store, "main", "main.a/b")).toBeNull();
  });

  it("refuses an expired version and a profile that is not an object", async () => {
    await expect(readProfile(store, old, "main.towns")).rejects.toThrow(ExpiredError);
    await expect(readProfile(store, "main", "main.bad")).rejects.toThrow(FdlError);
  });
});
