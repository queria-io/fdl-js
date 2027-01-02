import { readFileSync } from "node:fs";
import { expect, it, vi } from "vitest";
import { connect, connectCatalog, resolve, versions, type Fetch } from "../src/index.js";
import { transport } from "../src/transport.js";

const root = "https://example.org/lake/";
const query = 'SELECT i FROM "main.gone" ORDER BY i';
const reason = new Error("superseded");
function fixture(dir = "rest-repo"): Fetch {
  return async (url, init) => {
    const bytes = readFileSync(
      new URL("./fixture/" + dir + "/" + url.slice(root.length), import.meta.url),
    );
    const range = /bytes=(\d+)-(\d+)/.exec(new Headers(init?.headers).get("range") ?? "");
    return new Response(
      Uint8Array.from(range ? bytes.subarray(Number(range[1]), Number(range[2]) + 1) : bytes),
      { status: range ? 206 : 200 },
    );
  };
}

// Delay only the targeted request. A missing signal must fail instead of hanging.
function pause(match: string, dir?: string) {
  const read = fixture(dir);
  const controller = new AbortController();
  const { signal } = controller;
  let notify: () => void = () => {};
  const started = new Promise<void>((resolve) => {
    notify = resolve;
  });
  const fetch: Fetch = async (url, init) => {
    if (url.includes(match) && init?.signal === signal) {
      notify();
      signal.throwIfAborted();
      return new Promise((_, reject) =>
        signal.addEventListener("abort", () => reject(signal.reason), { once: true }),
      );
    }
    return read(url, init);
  };
  return { controller, signal, fetch, started };
}

it.each(
  ["/tables/gone", "snap-", "data.avro", "deletes.avro", ".puffin", ".parquet"].flatMap((path) =>
    [false, true].map((prefetch) => ({ path, prefetch })),
  ),
)(
  "cancels an in-flight $path (prefetch=$prefetch) without affecting concurrent or later queries",
  async ({ path: match, prefetch }) => {
    const { fetch, controller, signal, started } = pause(match);
    const db = await connect(root, { fetch, coalesceRanges: true, prefetchMetadata: prefetch });
    const read = async (s?: AbortSignal) => (await db.query(query, { signal: s })).toArray();
    const pending = read(signal);
    await Promise.race([
      started,
      pending.then(() => {
        throw Error("signal missing at " + match);
      }),
    ]);
    const other = read();
    controller.abort(reason);
    await expect(pending).rejects.toThrow("superseded");
    expect(await other).toHaveLength(5);
    expect(await read()).toHaveLength(5);
  },
);

it("cancels the exact reader while collecting columns across package aliases", async () => {
  const { fetch, controller, signal, started } = pause(".parquet", "precise");
  const db = await connect({ p: { url: root, fetch } });
  const pending = db
    .query('SELECT amount FROM "p.main.precise"', { signal })
    .then((r) => r.toColumns());
  await Promise.race([
    started,
    pending.then(() => {
      throw Error("missing signal");
    }),
  ]);
  controller.abort(reason);
  await expect(pending).rejects.toThrow("superseded");
});

it("scopes cancellation to the individual operation", async () => {
  const fetch = vi.fn(fixture());
  const controller = new AbortController();
  const signal = controller.signal;
  const db = await connect(root, { fetch, signal });
  expect(fetch.mock.calls.map((c) => c[1]?.signal)).toEqual([signal, signal, signal]);
  controller.abort(reason);
  expect(await (await db.query(query)).toArray()).toHaveLength(5);
  const count = fetch.mock.calls.length;
  for (const pending of [
    versions(root, { fetch, signal }),
    resolve(root, { fetch, signal }),
    connectCatalog(db.catalogUrl!, { fetch, signal }),
    connect({ x: { url: root, fetch } }, { signal }),
    db.describe({ signal }),
    db.dependencies({ signal }),
  ]) {
    await expect(pending).rejects.toBe(reason);
  }
  expect(fetch).toHaveBeenCalledTimes(count);
});

it("does not share in-flight manifest cancellation across callers", async () => {
  const { fetch, signal, controller, started } = pause("datapackage-");
  const db = await resolve(root, { fetch });
  const pending = db.dependencies({ signal });
  await started;
  const other = db.describe();
  controller.abort(reason);
  await expect(pending).rejects.toBe(reason);
  expect((await other)["fdl:commit"]).toBe(db.commit);
  expect(await db.dependencies()).toEqual({});
});

it("passes the signal to HEAD and skips queued ranges after cancellation", async () => {
  const fetch = vi.fn(
    async (_url: string, _init?: RequestInit) =>
      new Response(null, { headers: { "content-length": "100" } }),
  );
  const c = new AbortController();
  const file = await transport(root, { fetch, coalesceRanges: true }).reader(
    root + "data.parquet",
    undefined,
    c.signal,
  );
  expect(fetch.mock.calls[0][1]?.signal).toBe(c.signal);
  const pending = Promise.all([file.slice(0, 4), file.slice(5, 10)]);
  c.abort(reason);
  await expect(pending).rejects.toBe(reason);
  await expect(file.slice(2, 4)).rejects.toBe(reason);
  expect(fetch).toHaveBeenCalledTimes(1);
});

it.each(["datapackage.json", "/v1/config"])("cancels connection setup during %s", async (match) => {
  const { fetch, signal, controller, started } = pause(match);
  const pending = connect({ lake: { url: root, fetch } }, { signal });
  await started;
  controller.abort(reason);
  await expect(pending).rejects.toBe(reason);
});

it("does not cache a range if a custom transport returns its body after cancellation", async () => {
  const controller = new AbortController();
  const fetch = vi.fn(async () => {
    const response = new Response(Uint8Array.of(1, 2), { status: 206 });
    const bytes = response.arrayBuffer.bind(response);
    response.arrayBuffer = async () => {
      const data = await bytes();
      controller.abort(reason);
      return data;
    };
    return response;
  });
  const io = transport(root, { fetch });
  const file = await io.reader(root + "data.parquet", 10, controller.signal);
  await expect(file.slice(2, 4)).rejects.toBe(reason);
  const retry = await io.reader(root + "data.parquet", 10);
  expect(new Uint8Array(await retry.slice(2, 4))).toEqual(Uint8Array.of(1, 2));
  expect(fetch).toHaveBeenCalledTimes(2);
});
