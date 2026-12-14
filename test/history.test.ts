import { describe, expect, it } from "vitest";
import { fileStore } from "../src/node.js";
import {
  ExpiredError,
  FdlError,
  isAncestor,
  log,
  mergeBases,
  openAsOf,
  readRecord,
  resolveAsOf,
} from "../src/index.js";
import type { Store } from "../src/store.js";

const inMemory = (objects: Record<string, string>): Store => ({
  text: async (key) => objects[key] ?? null,
  size: async () => null,
  range: async () => new ArrayBuffer(0),
});

const id = (n: number) => `01a20000-0000-7000-8000-${String(n).padStart(12, "0")}`;

// 1 ← 2 ← 3 ← 6 (main, 6 merges 5), and 2 ← 4 ← 5 (feature). 1 is expired
const graph: [number, number[], number][] = [
  [1, [], 1],
  [2, [1], 2],
  [3, [2], 3],
  [4, [2], 3],
  [5, [4], 4],
  [6, [3, 5], 4],
];
const repo = inMemory({
  "fdl.json": '{"fdl":"0.1"}',
  HEAD: "ref: refs/heads/main\n",
  "refs/heads/main": `${id(6)}\n`,
  "refs/heads/feature": `${id(5)}\n`,
  [`versions/${id(1)}/expired.json`]: "{}",
  ...Object.fromEntries(
    graph.map(([n, parents, seq]) => [
      `versions/${id(n)}/version.json`,
      JSON.stringify({
        fdl: "0.1",
        id: id(n),
        seq,
        parents: parents.map(id),
        created_at: `2026-01-0${n}T00:00:00Z`,
        author: { name: "example" },
        message: `v${n}`,
      }),
    ]),
  ),
});

describe("readRecord", () => {
  it("reads an expired version's record and marks it", async () => {
    expect((await readRecord(repo, id(1))).expired).toBe(true);
    expect((await readRecord(repo, id(2))).expired).toBe(false);
  });

  it("refuses a parent that is not a version ID", async () => {
    const bad = inMemory({
      [`versions/${id(2)}/version.json`]: JSON.stringify({
        fdl: "0.1",
        id: id(2),
        parents: ["../x"],
      }),
    });
    await expect(readRecord(bad, id(2))).rejects.toThrow(FdlError);
  });

  it("throws ExpiredError for a withdrawn version without its record", async () => {
    const gone = inMemory({ [`versions/${id(2)}/expired.json`]: "{}" });
    await expect(readRecord(gone, id(2))).rejects.toThrow(ExpiredError);
  });
});

describe("log", () => {
  it("lists first parents, newest first", async () => {
    const ids = (await log(repo)).map((e) => e.record.id);
    expect(ids).toEqual([6, 3, 2, 1].map(id));
    expect((await log(repo, "feature")).map((e) => e.record.seq)).toEqual([4, 3, 2, 1]);
  });

  it("pages with limit", async () => {
    const page = await log(repo, "main", { limit: 2 });
    expect(page.map((e) => e.record.id)).toEqual([id(6), id(3)]);
    const next = await log(repo, page[1]!.record.parents[0], { limit: 2 });
    expect(next.map((e) => [e.record.id, e.expired])).toEqual([
      [id(2), false],
      [id(1), true],
    ]);
    expect(await log(repo, "main", { limit: 0 })).toEqual([]);
    await expect(log(repo, "main", { limit: 1.5 })).rejects.toThrow(FdlError);
  });

  it("lists the fixture's two versions", async () => {
    const store = fileStore(new URL("./fixture/repo/", import.meta.url).pathname);
    expect((await log(store)).map((e) => e.record.seq)).toEqual([2, 1]);
  });
});

describe("isAncestor", () => {
  it("follows every parent by default", async () => {
    expect(await isAncestor(repo, id(5), "main")).toBe(true);
    expect(await isAncestor(repo, id(1), id(5))).toBe(true);
    expect(await isAncestor(repo, id(6), id(6))).toBe(true);
    expect(await isAncestor(repo, id(4), id(3))).toBe(false);
    expect(await isAncestor(repo, "main", "feature")).toBe(false);
  });

  it("follows first parents with firstParent", async () => {
    expect(await isAncestor(repo, id(5), "main", { firstParent: true })).toBe(false);
    expect(await isAncestor(repo, id(2), "main", { firstParent: true })).toBe(true);
  });
});

describe("mergeBases", () => {
  it("finds where two branches parted", async () => {
    expect(await mergeBases(repo, id(3), "feature")).toEqual([id(2)]);
  });

  it("is the older one when one is behind the other", async () => {
    expect(await mergeBases(repo, id(1), id(3))).toEqual([id(1)]);
    expect(await mergeBases(repo, "main", "feature")).toEqual([id(5)]);
  });
});

describe("resolveAsOf", () => {
  it("finds the version the branch held at a time", async () => {
    expect(await resolveAsOf(repo, "2026-01-03T12:00:00Z")).toBe(id(3));
    expect(await resolveAsOf(repo, new Date("2026-01-06T00:00:00Z"))).toBe(id(6));
    expect(await resolveAsOf(repo, "2026-01-05T00:00:00Z", "feature")).toBe(id(5));
    // main held 3 until 6 was made, though 4 and 5 were made before
    expect(await resolveAsOf(repo, "2026-01-05T00:00:00Z")).toBe(id(3));
    expect(await resolveAsOf(repo, "2025-12-31T00:00:00Z")).toBeNull();
    await expect(resolveAsOf(repo, "yesterday")).rejects.toThrow(FdlError);
  });

  it("reads a time without an offset as UTC, and a date alone as its start in UTC", async () => {
    expect(await resolveAsOf(repo, "2026-01-03T00:00:00")).toBe(id(3));
    expect(await resolveAsOf(repo, "2026-01-02T23:59:59")).toBe(id(2));
    expect(await resolveAsOf(repo, "2026-01-03 00:00")).toBe(id(3));
    expect(await resolveAsOf(repo, "2026-01-03")).toBe(id(3));
    expect(await resolveAsOf(repo, "2026-01-03T09:00:00+09:00")).toBe(id(3));
    expect(await resolveAsOf(repo, "2026-01-03T08:59:59+09:00")).toBe(id(2));
  });

  it("stops at a version whose created_at is not a time", async () => {
    const broken = inMemory({
      "fdl.json": '{"fdl":"0.1"}',
      HEAD: "ref: refs/heads/main\n",
      "refs/heads/main": `${id(2)}\n`,
      ...Object.fromEntries(
        [
          [1, [], "2026-01-01T00:00:00Z"],
          [2, [1], "not a time"],
        ].map(([n, parents, created_at]) => [
          `versions/${id(n as number)}/version.json`,
          JSON.stringify({
            fdl: "0.1",
            id: id(n as number),
            seq: n,
            parents: (parents as number[]).map(id),
            created_at,
            author: { name: "example" },
            message: `v${n}`,
          }),
        ]),
      ),
    });
    await expect(resolveAsOf(broken, "2026-02-01T00:00:00Z")).rejects.toThrow(
      /has no valid created_at/,
    );
  });

  it("opens the version, refusing an expired one", async () => {
    await expect(openAsOf(repo, "2026-01-01T12:00:00Z")).rejects.toThrow(ExpiredError);
    await expect(openAsOf(repo, "2025-01-01T00:00:00Z")).rejects.toThrow(FdlError);
    const store = fileStore(new URL("./fixture/repo/", import.meta.url).pathname);
    const version = await openAsOf(store, "2026-11-23T04:33:26Z");
    expect(version.record.seq).toBe(1);
  });
});
