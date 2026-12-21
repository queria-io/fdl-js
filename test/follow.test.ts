import { describe, expect, it } from "vitest";
import { follow } from "../src/follow.js";
import { fileStore } from "../src/node.js";
import { readVersion, resolve } from "../src/repo.js";
import type { Store } from "../src/store.js";

const store = fileStore(new URL("./fixture/repo/", import.meta.url).pathname);

// The fixture (test/make-fixture.sh) has two versions; main holds the second. The test moves main
const moving = async () => {
  const second = await resolve(store);
  const first = (await readVersion(store, second)).record.parents[0]!;
  let main: string | null = `${first}\n`;
  const moved: Store = {
    ...store,
    text: async (key) => (key === "refs/heads/main" ? main : store.text(key)),
  };
  return { first, second, moved, move: (to: string | null) => (main = to) };
};

describe("follow", () => {
  it("loads once per version and picks up a moved ref after the re-read", async () => {
    const { first, second, moved, move } = await moving();
    const loads: string[] = [];
    const followed = follow(moved, (v) => {
      loads.push(v.record.id);
      return v.record.seq;
    });
    const pending: Promise<unknown>[] = [];
    const waitUntil = (p: Promise<unknown>) => void pending.push(p);

    expect((await followed(waitUntil)).version.record.id).toBe(first);
    await Promise.all(pending.splice(0));
    expect((await followed(waitUntil)).value).toBe(1);
    await Promise.all(pending.splice(0));
    expect(loads).toEqual([first]);

    move(`${second}\n`);
    expect((await followed(waitUntil)).version.record.id).toBe(first);
    await Promise.all(pending.splice(0));
    const after = await followed();
    expect(after.version.record.id).toBe(second);
    expect(after.value).toBe(2);
    expect(loads).toEqual([first, second]);
  });

  it("keeps the held version when the re-read fails", async () => {
    const { first, moved, move } = await moving();
    const followed = follow(moved, (v) => v.record.id);
    await followed();
    move(null);
    const pending: Promise<unknown>[] = [];
    await followed((p) => void pending.push(p));
    await Promise.all(pending);
    expect((await followed()).value).toBe(first);
  });

  it("reads a version ID once and never moves", async () => {
    const { first, moved, move } = await moving();
    const followed = follow(moved, (v) => v.record.id, first);
    move(null);
    expect((await followed()).value).toBe(first);
    expect((await followed()).value).toBe(first);
  });

  it("does not keep a failed load", async () => {
    const { moved } = await moving();
    let fail = true;
    const followed = follow(moved, async (v) => {
      if (fail) throw new Error("load failed");
      return v.record.seq;
    });
    await expect(followed()).rejects.toThrow("load failed");
    fail = false;
    expect((await followed()).value).toBe(1);
  });
});
