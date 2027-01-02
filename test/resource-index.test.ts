import { readFile } from "node:fs/promises";
import { expect, it } from "vitest";
import { connect, resolve } from "../src/index.js";

const root = "https://example.org/reports/";
const logical = "files/reader's guide.txt";

function fixture(payload = "fixture\n") {
  const keys: string[] = [];
  async function request(url: string, init?: RequestInit) {
    expect(url.startsWith(root)).toBe(true);
    const headers = new Headers(init?.headers);
    expect(headers.get("authorization")).toBe("Bearer example");
    expect(init?.redirect).toBe("manual");
    const key = url.slice(root.length);
    keys.push(key);
    if (key.startsWith("assets/")) return new Response(payload);
    const data = await readFile(new URL("./fixture/resource-index/" + key, import.meta.url));
    if (init?.method === "HEAD")
      return new Response(null, { headers: { "content-length": String(data.length) } });
    const range = /^bytes=(\d+)-(\d*)$/.exec(headers.get("range") ?? "");
    if (!range) return new Response(Uint8Array.from(data));
    const end = range[2] ? Number(range[2]) + 1 : data.length;
    return new Response(Uint8Array.from(data.subarray(Number(range[1]), end)), { status: 206 });
  }
  return { keys, options: { fetch: request, token: "example" } };
}

it("reads an indexed name literally, honors deletes, and keeps setup lazy", async () => {
  const { keys, options } = fixture();
  const pkg = await resolve(root, options);
  const file = pkg.resource(logical);
  expect(keys).toEqual(["datapackage.json"]);
  await expect(pkg.resource("../bad").bytes()).rejects.toThrow("invalid resource name");
  expect(keys.some((k) => k.startsWith("rest/"))).toBe(false);
  expect(await file.text()).toBe("fixture\n");
  expect(keys).toContain("rest/" + pkg.commit + "/v1/namespaces/fdl/tables/resources");
  expect(keys.some((k) => k.endsWith(".puffin"))).toBe(true);
  for (const name of ["removed", "' OR 1=1 --"]) {
    await expect(pkg.resource(name).bytes()).rejects.toThrow("unknown resource");
  }
  expect(keys.filter((k) => k.startsWith("assets/"))).toHaveLength(1);
});

it("keeps direct resources independent of catalog availability", async () => {
  const { keys, options } = fixture("# reports\n");
  const pkg = await resolve(root, options);
  expect(await pkg.resource("README.md").text()).toBe("# reports\n");
  expect(keys.some((k) => k.startsWith("rest/"))).toBe(false);
});

it("shares the catalog with SQL and reads the same pin through a multi-package connection", async () => {
  const { keys, options } = fixture();
  const db = await connect({ docs: { url: root, ...options } });
  const rows = await (await db.query('SELECT name FROM "docs.fdl.resources"')).toArray();
  expect(rows.map((r) => r.name)).toContain(logical);
  const file = db.datasets.docs!.resource(logical);
  await expect(file.bytes({ signal: AbortSignal.abort() })).rejects.toMatchObject({
    name: "AbortError",
  });
  expect(await file.text()).toBe("fixture\n");
  expect(keys.filter((k) => k.endsWith("/config"))).toHaveLength(1);
  expect(keys.filter((k) => k.endsWith("/tables/resources"))).toHaveLength(1);
});

it("rejects duplicates and unsafe paths before fetching any file, then verifies length and digest", async () => {
  const { keys, options } = fixture("changed\n");
  const pkg = await connect(root, options);
  await expect(pkg.resource("ambiguous").bytes()).rejects.toThrow("ambiguous resource");
  await expect(pkg.resource("invalid").bytes()).rejects.toThrow("invalid file resource");
  expect(keys.some((k) => k.startsWith("assets/"))).toBe(false);
  await expect(pkg.resource("short").bytes()).rejects.toThrow("size mismatch");
  await expect(pkg.resource(logical).bytes()).rejects.toThrow("SHA-256 mismatch");
});
