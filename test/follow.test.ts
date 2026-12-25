import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { follow } from "../src/follow.js";
import { fileStore } from "../src/node.js";
import { ExpiredError, type Version } from "../src/repo.js";
import type { Store } from "../src/store.js";

const store = fileStore(new URL("./fixture/repo/", import.meta.url).pathname);
const list = JSON.parse((await store.text("datapackage.json"))!);

/** The fixture with only its first versions published, which the test adds to */
const publishing = () => {
  const reads: string[] = [];
  let count = 1;
  let reason: string | undefined;
  let unlisted = false;
  const s: Store = {
    ...store,
    text: async (key) => {
      reads.push(key);
      if (key !== "datapackage.json")
        return reason ? JSON.stringify({ "fdl:withdrawn": reason }) : store.text(key);
      if (count === 0) return null;
      const resources = list.resources
        .slice(unlisted ? 1 : 0, count)
        .map((v: object) => (reason ? { ...v, "fdl:withdrawn": reason } : v));
      return JSON.stringify({ ...list, resources });
    },
  };
  return {
    store: s,
    reads,
    publish: (n: number) => (count = n),
    /** Withdraws every version, as fdl withdraw does: in the list, and in place of the manifests */
    withdraw: (why: string) => (reason = why),
    /** Leaves the first version out of the list, like a commit that is pushed and not published */
    unlist: () => (unlisted = true),
  };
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

  it.each(["latest", "^1", "1.0.0", "commit", "unlisted commit"])(
    "lets go of a withdrawn version and says so (%s)",
    async (kind) => {
      const { store: s, withdraw, unlist } = publishing();
      const { commit } = (await follow(s, () => null, "1.0.0")()).version;
      if (kind === "unlisted commit") unlist();
      const followed = follow(s, (v) => v.commit, kind.endsWith("commit") ? commit : kind);
      const { waitUntil, settle } = collector();
      expect((await followed(waitUntil)).value).toBe(commit);
      withdraw("private rows");
      later();
      await followed(waitUntil);
      await settle();
      await expect(followed(waitUntil)).rejects.toThrow(ExpiredError);
      await expect(followed(waitUntil)).rejects.toThrow("private rows");
    },
  );

  it("stays in the range, and loads a pinned version once", async () => {
    const { store: s, publish } = publishing();
    const { commit } = (await follow(s, () => null, "1.0.0")()).version;
    for (const rev of ["^1", "1.0.0", commit]) {
      publish(1);
      let loads = 0;
      const followed = follow(s, (v) => (loads++, v.number), rev);
      const { waitUntil, settle } = collector();
      await followed(waitUntil);
      publish(3);
      later();
      await followed(waitUntil);
      expect(await settle()).toEqual([{ status: "fulfilled", value: undefined }]);
      expect((await followed()).value).toBe("1.0.0");
      expect(loads).toBe(1);
    }
  });
});
