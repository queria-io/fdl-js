import { createHash } from "node:crypto";
import { expect, it, vi } from "vitest";
import { connect, resolve, FdlError } from "../src/index.js";

const hash = (body: unknown) =>
  "sha256:" + createHash("sha256").update(JSON.stringify(body)).digest("hex");
const root = "https://example.org/finance/";
const commit = "01a2c94b-1549-7234-8594-079f990ffcd5";
const pin = {
  name: "company",
  url: "https://other.example.org/company",
  id: "0199a000-0000-7000-8000-000000000001",
  version: "2.1.3",
  commit: "019b57a1-0000-7000-8000-000000000001",
  hash: "sha256:" + "a".repeat(64),
};
function source(pins?: unknown, legacy = false, extra: Record<string, unknown> = {}) {
  const body = {
    $schema: "https://fdl.queria.io/schemas/v2/manifest.json",
    id: commit,
    name: "finance",
    created: "2026-01-01T00:00:00Z",
    "fdl:commit": commit,
    resources: [],
    ...(legacy ? { "fdl:dependencies": pins, "fdl:definitions": [pin] } : { dependencies: pins }),
    ...extra,
  };
  return vi.fn(async (url: string, init?: RequestInit) => {
    expect(new Headers(init?.headers).get("authorization")).toBe("Bearer parent");
    if (url === root + "datapackage.json")
      return Response.json({
        name: "finance",
        id: commit,
        resources: [
          {
            path: "datapackage-" + commit + ".json",
            name: "1.2.3",
            "fdl:commit": commit,
            hash: hash(body),
          },
        ],
      });
    expect(url).toBe(root + "datapackage-" + commit + ".json");
    return Response.json(body);
  });
}

it("resolves direct pinned catalogs from one shared description without fetching upstream", async () => {
  const fetch = source([pin, { ...pin, name: "industry", url: "https://data.example.org/i/" }]);
  const db = await resolve(root, { token: "parent", fetch });
  expect(fetch).toHaveBeenCalledTimes(1);
  const [metadata, deps] = await Promise.all([db.describe(), db.dependencies()]);
  expect(deps.company).toEqual({
    ...pin,
    url: pin.url + "/",
    catalogUrl: pin.url + "/rest/" + pin.commit,
  });
  expect(deps.industry?.catalogUrl).toBe("https://data.example.org/i/rest/" + pin.commit);
  metadata.dependencies = [];
  expect((await db.dependencies()).company).toEqual(deps.company);
  expect(fetch).toHaveBeenCalledTimes(2);
});

it.each(["fdl:dependencies", "fdl:definitions"])(
  "rejects published pins mixed with %s",
  async (key) => {
    const fetch = source([pin], false, { [key]: [pin] });
    const db = await resolve(root, { token: "parent", fetch });
    await expect(db.dependencies()).rejects.toThrow(/Unsupported dependency lists/);
  },
);

it("rejects retired dependency keys even without dependencies", async () => {
  const db = await resolve(root, { token: "parent", fetch: source([pin], true) });
  await expect(db.dependencies()).rejects.toThrow(/Unsupported dependency lists/);
});

it.each([
  { pins: { company: pin } },
  { pins: [pin, pin] },
  { pins: [null] },
  ...[
    { commit: "../bad" },
    { id: "bad" },
    { version: "^2" },
    { name: "a.b" },
    { hash: "missing" },
    { url: "https://user:password@example.org/" },
    { url: "https://example.org/?token=secret" },
  ].map((change) => ({ pins: [{ ...pin, ...change }] })),
])("rejects malformed pins %#", async ({ pins }) => {
  const db = await resolve(root, { token: "parent", fetch: source(pins) });
  await expect(db.dependencies()).rejects.toThrow(FdlError);
});
it("allows retry after a failed description request", async () => {
  const fetch = source([pin]);
  const db = await resolve(root, { token: "parent", fetch });
  fetch.mockResolvedValueOnce(new Response(null, { status: 503 }));
  await expect(db.describe()).rejects.toThrow(/503/);
  expect((await db.dependencies()).company?.commit).toBe(pin.commit);
  expect(fetch).toHaveBeenCalledTimes(3);
});

it("lists file pins without opening files or deriving HTTP endpoints", async () => {
  const fetch = source([pin, { ...pin, name: "__proto__", url: "file:///tmp/archive/" }]);
  const deps = await (await resolve(root, { token: "parent", fetch })).dependencies();
  expect(Object.getPrototypeOf(deps)).toBeNull();
  expect(deps.__proto__).toEqual({ ...pin, name: "__proto__", url: "file:///tmp/archive/" });
  expect(fetch).toHaveBeenCalledTimes(2);
});

it("connects an alias with pins and no local resources without requesting REST", async () => {
  const fetch = source([pin]);
  const db = await connect({ parent: { url: root, fetch, token: "parent" } });
  expect(db.datasets.parent).not.toHaveProperty("catalogUrl");
  expect((await db.datasets.parent.dependencies()).company?.commit).toBe(pin.commit);
  await expect(db.query('SELECT * FROM "parent.main.missing"')).rejects.toThrow(/no tables/);
  expect(fetch).toHaveBeenCalledTimes(2);
});

it("rejects incompatible releases of the same dataset version under different aliases", async () => {
  const fetch = source([pin, { ...pin, name: "mirror", hash: "sha256:" + "b".repeat(64) }]);
  const parent = await resolve(root, { token: "parent", fetch });
  await expect(parent.dependencies()).rejects.toThrow(/Conflicting dependency pins/);
  expect(fetch).toHaveBeenCalledTimes(2);
});
