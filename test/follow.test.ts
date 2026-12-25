import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { follow } from "../src/follow.js";
import { fileStore } from "../src/node.js";
import type { Version } from "../src/repo.js";
import type { Store } from "../src/store.js";

const store = fileStore(new URL("./fixture/repo/", import.meta.url).pathname);
const list = JSON.parse((await store.text("datapackage.json"))!);

/** The fixture with only its first versions published, which the test adds to */
const publishing = () => {
  const reads: string[] = [];
  let count = 1;
  const s: Store = {
    ...store,
    text: async (key) => {
      reads.push(key);
      if (key !== "datapackage.json") return store.text(key);
      return count === 0
        ? null
        : JSON.stringify({ ...list, resources: list.resources.slice(0, count) });
    },
  };
  return { store: s, reads, publish: (n: number) => (count = n) };
};

/** Collects what a call passes to waitUntil */
const collector = () => {
  const pending: Promise<unknown>[] = [];
  return {
    waitUntil: (p: Promise<unknown>) => void pending.push(p),
    count: () => pending.length,
    settle: () => Promise.allSettled(pending.splice(0)),
  };
};

const later = () => vi.setSystemTime(Date.now() + 60_000);

describe("follow", () => {
  beforeEach(() => void vi.useFakeTimers({ toFake: ["Date"] }));
  afterEach(() => void vi.useRealTimers());

  it("answers with the held version and replaces it once the new one is loaded", async () => {
    const { store: s, publish } = publishing();
    const loads: (string | undefined)[] = [];
    const followed = follow(s, (v) => (loads.push(v.number), v.number));
    const { waitUntil, settle } = collector();
    expect((await followed(waitUntil)).value).toBe("1.0.0");
    publish(2);
    later();
    expect((await followed(waitUntil)).value).toBe("1.0.0");
    await settle();
    const after = await followed(waitUntil);
    expect([after.version.number, after.value]).toEqual(["2.0.0", "2.0.0"]);
    expect(loads).toEqual(["1.0.0", "2.0.0"]);
  });

  it("reads the version list at most once a minute, and nothing more when it has not changed", async () => {
    const { store: s, reads } = publishing();
    const followed = follow(s, () => null);
    const { waitUntil, settle, count } = collector();
    await followed(waitUntil);
    await followed(waitUntil);
    expect(count()).toBe(0);
    reads.length = 0;
    later();
    await followed(waitUntil);
    await followed(waitUntil);
    expect(count()).toBe(1);
    await settle();
    expect(reads).toEqual(["datapackage.json"]);
  });

  it("keeps the held version when the read fails, and tells waitUntil", async () => {
    const { store: s, publish } = publishing();
    const followed = follow(s, (v) => v.number);
    const { waitUntil, settle } = collector();
    await followed();
    publish(0);
    later();
    await followed(waitUntil);
    expect((await settle())[0]!.status).toBe("rejected");
    expect((await followed()).value).toBe("1.0.0");
  });

  it("keeps the held version when the new one does not load, and tries again", async () => {
    const { store: s, publish } = publishing();
    let broken = true;
    const load = (v: Version) => {
      if (broken && v.number === "2.0.0") throw new Error("no such column");
      return v.number;
    };
    const followed = follow(s, load);
    const { waitUntil, settle } = collector();
    await followed();
    publish(2);
    later();
    await followed(waitUntil);
    await settle();
    expect((await followed()).value).toBe("1.0.0");
    broken = false;
    later();
    await followed(waitUntil);
    await settle();
    expect((await followed()).value).toBe("2.0.0");
  });

  it("does not keep a failed first load", async () => {
    let fail = true;
    const followed = follow(store, () => {
      if (fail) throw new Error("load failed");
      return "loaded";
    });
    await expect(followed()).rejects.toThrow("load failed");
    fail = false;
    expect((await followed()).value).toBe("loaded");
  });

  it("does not hand a load in flight to another caller", async () => {
    let first = true;
    const followed = follow(store, (v) => {
      // The first load never settles, like one whose request was cut off
      if (first) return ((first = false), new Promise<string>(() => {}));
      return v.number!;
    });
    void followed();
    await vi.waitFor(() => expect(first).toBe(false));
    expect((await followed()).value).toBe("2.0.1");
  });

  it("stays in the range, and never reads a pinned version again", async () => {
    const { store: s, publish } = publishing();
    const { commit } = (await follow(s, () => null, "1.0.0")()).version;
    for (const rev of ["^1", "1.0.0", commit]) {
      publish(1);
      const followed = follow(s, (v) => v.number, rev);
      const { waitUntil, settle, count } = collector();
      await followed(waitUntil);
      publish(3);
      later();
      await followed(waitUntil);
      expect(count()).toBe(rev === "^1" ? 1 : 0);
      await settle();
      expect((await followed()).value).toBe("1.0.0");
    }
  });
});
