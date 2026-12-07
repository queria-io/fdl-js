import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { describe, expect, it } from "vitest";
import { mirror, type Sink } from "../src/mirror.js";
import { sign } from "../src/s3.js";

const dir = new URL("./fixture/repo/", import.meta.url).pathname;

const origin: typeof fetch = async (input) => {
  const body = await readFile(dir + String(input).replace("https://example.org/lake/", "")).catch(
    () => null,
  );
  return body
    ? new Response(new Uint8Array(body), { headers: { "content-length": String(body.length) } })
    : new Response("missing", { status: 404 });
};

const memory = (): Sink & { files: Map<string, Uint8Array> } => {
  const files = new Map<string, Uint8Array>();
  return {
    files,
    size: async (key) => files.get(key)?.length ?? null,
    put: async (key, body) => {
      files.set(key, new Uint8Array(await new Response(body as BodyInit).arrayBuffer()));
    },
    list: async (prefix) => [...files.keys()].filter((k) => k.startsWith(prefix)),
    delete: async (keys) => {
      keys.forEach((k) => files.delete(k));
    },
  };
};

const options = { fetch: origin, perMinute: 60_000 };

describe("mirror", () => {
  it("copies the default branch, data files first and the ref last", async () => {
    const sink = memory();
    const result = await mirror("https://example.org/lake/", sink, options);
    expect([...sink.files.keys()].at(-1)).toBe("HEAD");
    expect(sink.files.has("refs/heads/main")).toBe(true);
    expect(sink.files.has(`versions/${result.version}/version.json`)).toBe(true);
    expect([...sink.files.keys()].some((k) => k.startsWith("tables/"))).toBe(true);
    expect(new TextDecoder().decode(sink.files.get("refs/heads/main"))).toBe(`${result.version}\n`);
  });

  it("skips what is there and copies nothing but the refs the second time", async () => {
    const sink = memory();
    await mirror("https://example.org/lake/", sink, options);
    const second = await mirror("https://example.org/lake/", sink, options);
    expect(second.copied.some((k) => k.startsWith("tables/"))).toBe(false);
    expect(second.skipped).toBeGreaterThan(0);
  });

  it("copies the assets the asset columns point at, and keeps them when pruning", async () => {
    const sink = memory();
    const sha = "a".repeat(64);
    const id = "01a206ae-2eac-7320-a8e3-9ad547aa02cc";
    const read = async (path: string) => readFile(`${dir}versions/${id}/${path}`, "utf8");
    const tables = JSON.parse(await read("tables.json"));
    const first = Object.keys(tables.tables)[0]!;
    tables.tables[first].assets = ["tile"];
    const tablesText = JSON.stringify(tables);
    const record = JSON.parse(await read("version.json"));
    record.tables = {
      bytes: tablesText.length,
      sha256: createHash("sha256").update(tablesText).digest("hex"),
    };
    const serve: typeof fetch = async (input, init) => {
      const url = String(input);
      if (url.endsWith(`versions/${id}/tables.json`)) return new Response(tablesText);
      if (url.endsWith(`versions/${id}/version.json`)) return new Response(JSON.stringify(record));
      if (url.endsWith(`assets/${sha}`))
        return new Response("tile", { headers: { "content-length": "4" } });
      return origin(input, init);
    };
    sink.files.set(`assets/${"b".repeat(64)}`, new Uint8Array(1));
    const result = await mirror("https://example.org/lake/", sink, {
      ...options,
      fetch: serve,
      assetValues: async () => [sha, null, "not a hash"],
      prune: true,
    });
    expect(new TextDecoder().decode(sink.files.get(`assets/${sha}`))).toBe("tile");
    expect(result.deleted).toEqual([`assets/${"b".repeat(64)}`]);
  });

  it("prunes files the copied version does not read", async () => {
    const sink = memory();
    sink.files.set("tables/old/ducklake-old.parquet", new Uint8Array(1));
    sink.files.set("versions/01a206ae-208d-782f-8b57-0000000000aa/version.json", new Uint8Array(1));
    const result = await mirror("https://example.org/lake/", sink, { ...options, prune: true });
    expect(result.deleted).toHaveLength(2);
    expect(sink.files.has("tables/old/ducklake-old.parquet")).toBe(false);
  });
});

describe("sign", () => {
  it("matches the signature of the S3 documentation's GET Bucket Lifecycle example", () => {
    // https://docs.aws.amazon.com/AmazonS3/latest/API/sig-v4-header-based-auth.html
    const headers = sign(
      {
        accessKeyId: "AKIAIOSFODNN7EXAMPLE",
        secretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        region: "us-east-1",
      },
      {
        method: "GET",
        host: "examplebucket.s3.amazonaws.com",
        path: "/",
        query: [["lifecycle", ""]],
        payload: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
      },
      new Date("2013-05-24T00:00:00Z"),
    );
    expect(headers.authorization).toContain(
      "Signature=fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543",
    );
  });
});
