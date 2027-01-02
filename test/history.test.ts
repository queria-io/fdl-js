import { readFileSync } from "node:fs";
import { expect, it, vi } from "vitest";
import { resolve, versions, FdlError } from "../src/index.js";

// Copied from queria-io/fdl tests/fixtures/calendar-history.json.
const index = JSON.parse(readFileSync(new URL("./calendar-history.json", import.meta.url), "utf8"));
const [first, second, , , modern, next] = index.resources;
const root = "https://example.org/calendar/";
const serve = (resources: unknown[], fields = {}) =>
  vi.fn(async () => Response.json({ ...index, resources, ...fields }));

it.each([
  [4, "1.2.1"],
  [5, "2.0.0"],
  [6, "2.0.1"],
] as const)("resolves calendar with %i published records", async (n, latest) => {
  const fetch = serve(index.resources.slice(0, n));
  expect((await resolve(root, { fetch })).version).toBe(latest);
  expect((await resolve(root, { fetch, version: "^1" })).version).toBe("1.2.1");
  for (const version of ["1.0.0", first["fdl:commit"]]) {
    expect(await resolve(root, { fetch, version })).toMatchObject({
      version: "1.0.0",
      manifestUrl: root + first.path,
      catalogUrl: root + "rest/" + first["fdl:commit"],
    });
  }
  expect(fetch).toHaveBeenCalledTimes(4);
});

it("uses legacy version without name and skips withdrawn releases only for floating selectors", async () => {
  const fetch = serve([
    { ...first, name: undefined },
    { ...second, "fdl:withdrawn": "removed", hash: undefined },
    modern,
  ]);
  expect((await resolve(root, { fetch, version: "^1" })).version).toBe("1.0.0");
  expect((await versions(root, { fetch }))[1].expired).toBe(true);
  for (const version of [second.name, second["fdl:commit"]])
    await expect(resolve(root, { version, fetch })).rejects.toThrow(/withdrawn/);
});

it("rejects ambiguous histories before reading descriptors", async () => {
  for (const resources of [
    [modern, first],
    [first, next],
    [first, modern, second],
    [next, modern],
    [{ ...first, name: "1.0.1" }],
    [{ ...first, "fdl:catalog": "catalog/wrong/" }],
    [{ ...first, "fdl:withdrawn": " " }],
    [{ ...first, "fdl:withdrawn": "removed", "fdl:expired": first.created }],
    [{ ...modern, "fdl:catalog": "catalog/" + modern["fdl:commit"] + "/" }],
    [{ ...modern, path: "commits/" + modern["fdl:commit"] + ".json" }],
  ]) {
    await expect(resolve(root, { fetch: serve(resources) })).rejects.toThrow(FdlError);
  }
  for (const fields of [{ id: undefined }, { profile: undefined }, { $schema: "unknown" }])
    await expect(resolve(root, { fetch: serve([first, modern], fields) })).rejects.toThrow(
      FdlError,
    );
});
