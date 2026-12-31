import { readFileSync } from "node:fs";
import { icebergManifests } from "icebird";
import { expect, it } from "vitest";
import { icebergResolver, type Fetch } from "../src/index.js";

const root = "https://example.org/lake/";
const url = root + "rest/01a2c94b-1549-7234-8594-079f990ffcd5";
it("accepts a pinned resolver directly in Icebird and does not leak its token", async () => {
  const calls: string[] = [];
  const fetch: Fetch = async (path, init) => {
    expect(new Headers(init?.headers).get("authorization")).toBe("Bearer test");
    calls.push(path);
    return new Response(
      Uint8Array.from(
        readFileSync(new URL("./fixture/rest-repo/" + path.slice(root.length), import.meta.url)),
      ),
    );
  };
  const resolver = await icebergResolver(url, { fetch, token: "test" });
  const metadata = await resolver.load("main.gone");
  expect(calls).toHaveLength(4);
  const manifests = await icebergManifests({ metadata, resolver });
  expect(manifests[0].entries.length).toBeGreaterThan(0);
  expect(await icebergManifests({ metadata, resolver })).toEqual(manifests);
  await expect(resolver.reader(root + "catalog/other/data.avro")).rejects.toThrow(
    "outside pinned commit",
  );
  await expect(resolver.reader("https://other.invalid/file.parquet")).rejects.toThrow(
    "outside dataset",
  );
  expect(calls).toHaveLength(4);
});
