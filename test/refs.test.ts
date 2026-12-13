import { describe, expect, it } from "vitest";
import { fileStore } from "../src/node.js";
import { listRefs } from "../src/index.js";
import type { Store } from "../src/store.js";

const inMemory = (objects: Record<string, string>): Store => ({
  text: async (key) => objects[key] ?? null,
  size: async () => null,
  range: async () => new ArrayBuffer(0),
});

const a = "01a20000-0000-7000-8000-000000000001";
const b = "01a20000-0000-7000-8000-000000000002";

describe("listRefs", () => {
  it("reads refs.json", async () => {
    const store = fileStore(new URL("./fixture/repo/", import.meta.url).pathname);
    expect(await listRefs(store)).toEqual({
      head: "refs/heads/main",
      refs: { "refs/heads/main": "01a206ae-2eac-7320-a8e3-9ad547aa02cc" },
      complete: true,
    });
  });

  it("leaves out entries not in the spec's form", async () => {
    const refs = {
      "refs/heads/main": a,
      "refs/tags/2025-final": b,
      "refs/heads/alice/fix": a,
      "refs/heads/Main": a,
      "refs/heads/../x": a,
      "refs/requests/1": a,
      [`refs/tags/${"x".repeat(129)}`]: a,
      "refs/heads/bad": "HEAD",
    };
    const store = inMemory({ "refs.json": JSON.stringify({ head: "refs/heads/main", refs }) });
    expect((await listRefs(store)).refs).toEqual({
      "refs/heads/main": a,
      "refs/tags/2025-final": b,
      "refs/heads/alice/fix": a,
    });
  });

  it("lists the default branch alone without refs.json", async () => {
    const store = inMemory({ HEAD: "ref: refs/heads/dev\n", "refs/heads/dev": `${a}\n` });
    expect(await listRefs(store)).toEqual({
      head: "refs/heads/dev",
      refs: { "refs/heads/dev": a },
      complete: false,
    });
    expect(await listRefs(inMemory({}))).toEqual({
      head: "refs/heads/main",
      refs: {},
      complete: false,
    });
  });

  it("falls back when refs.json names no branch as head", async () => {
    const store = inMemory({
      "refs.json": JSON.stringify({ head: "../HEAD", refs: {} }),
      "refs/heads/main": `${a}\n`,
    });
    expect(await listRefs(store)).toMatchObject({
      refs: { "refs/heads/main": a },
      complete: false,
    });
  });
});
