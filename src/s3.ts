// A mirror's destination in an S3-compatible bucket (R2, S3, MinIO), signed with SigV4 and path-style URLs.
// Bodies are sent unsigned (UNSIGNED-PAYLOAD) so that a data file streams through without being held in memory
import { createHash, createHmac } from "node:crypto";
import type { Sink } from "./mirror.js";

export type S3Config = {
  /** For R2: https://<account>.r2.cloudflarestorage.com */
  endpoint: string;
  bucket: string;
  /** Keys of the dataset start with this (ending in "/", or "") */
  prefix: string;
  accessKeyId: string;
  secretAccessKey: string;
  /** "auto" for R2 */
  region?: string;
  fetch?: typeof fetch;
};

const hmac = (key: Buffer | string, data: string) =>
  createHmac("sha256", key).update(data).digest();
const hex = (data: string) => createHash("sha256").update(data).digest("hex");
const encode = (s: string) =>
  encodeURIComponent(s).replace(
    /[!'()*]/g,
    (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`,
  );
const encodePath = (path: string) => path.split("/").map(encode).join("/");

/** The headers that sign a request (AWS Signature Version 4) */
export const sign = (
  c: Pick<S3Config, "accessKeyId" | "secretAccessKey" | "region">,
  req: { method: string; host: string; path: string; query: [string, string][]; payload: string },
  now: Date,
): Record<string, string> => {
  const stamp = now.toISOString().replace(/[-:]|\.\d{3}/g, "");
  const day = stamp.slice(0, 8);
  const scope = `${day}/${c.region ?? "auto"}/s3/aws4_request`;
  const headers = {
    host: req.host,
    "x-amz-content-sha256": req.payload,
    "x-amz-date": stamp,
  };
  const signedHeaders = Object.keys(headers).join(";");
  const canonical = [
    req.method,
    encodePath(req.path),
    req.query
      .map(([k, v]) => [encode(k), encode(v)] as const)
      .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
      .map(([k, v]) => `${k}=${v}`)
      .join("&"),
    Object.entries(headers)
      .map(([k, v]) => `${k}:${v}\n`)
      .join(""),
    signedHeaders,
    req.payload,
  ].join("\n");
  const key = [day, c.region ?? "auto", "s3", "aws4_request"].reduce(
    (k, part) => hmac(k, part),
    Buffer.from(`AWS4${c.secretAccessKey}`),
  );
  const signature = createHmac("sha256", key)
    .update(["AWS4-HMAC-SHA256", stamp, scope, hex(canonical)].join("\n"))
    .digest("hex");
  return {
    "x-amz-content-sha256": req.payload,
    "x-amz-date": stamp,
    authorization: `AWS4-HMAC-SHA256 Credential=${c.accessKeyId}/${scope}, SignedHeaders=${signedHeaders}, Signature=${signature}`,
  };
};

const UNSIGNED = "UNSIGNED-PAYLOAD";
const EMPTY = hex("");

export const s3Sink = (c: S3Config): Sink => {
  const f = c.fetch ?? fetch;
  const base = new URL(c.endpoint);
  const call = (
    method: string,
    key: string,
    { query = [], body, size }: { query?: [string, string][]; body?: BodyInit; size?: number } = {},
  ) => {
    const path = `/${c.bucket}/${key}`;
    const url = new URL(base);
    url.pathname = encodePath(path);
    url.search = new URLSearchParams(query).toString().replace(/\+/g, "%20");
    const headers = sign(
      c,
      { method, host: url.host, path, query, payload: body === undefined ? EMPTY : UNSIGNED },
      new Date(),
    );
    return f(url, {
      method,
      headers: size === undefined ? headers : { ...headers, "content-length": String(size) },
      body,
      // @ts-expect-error Node's fetch needs duplex to send a stream
      duplex: "half",
    });
  };
  const ok = async (res: Response, what: string) => {
    if (!res.ok) throw new Error(`${res.status} ${what}: ${(await res.text()).slice(0, 200)}`);
  };
  const listPage = async (prefix: string, token?: string): Promise<string[]> => {
    const res = await call("GET", "", {
      query: [
        ["list-type", "2"],
        ["prefix", c.prefix + prefix],
        ...(token ? [["continuation-token", token] as [string, string]] : []),
      ],
    });
    await ok(res, `list ${prefix}`);
    const xml = await res.text();
    const keys = [...xml.matchAll(/<Key>([^<]*)<\/Key>/g)].map((m) =>
      m[1]!.replaceAll("&amp;", "&").slice(c.prefix.length),
    );
    const next = /<NextContinuationToken>([^<]*)<\/NextContinuationToken>/.exec(xml)?.[1];
    return next ? [...keys, ...(await listPage(prefix, next))] : keys;
  };
  return {
    size: async (key) => {
      const res = await call("HEAD", c.prefix + key);
      if (res.status === 404) return null;
      await ok(res, `head ${key}`);
      return Number(res.headers.get("content-length"));
    },
    put: async (key, body, size) => {
      await ok(await call("PUT", c.prefix + key, { body: body as BodyInit, size }), `put ${key}`);
    },
    list: listPage,
    delete: async (keys) => {
      await Promise.all(
        keys.map(async (key) => {
          await ok(await call("DELETE", c.prefix + key), `delete ${key}`);
        }),
      );
    },
  };
};
