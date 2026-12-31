// A dataset in a local folder, for Node and other runtimes with node:fs
import { open, readFile, stat } from "node:fs/promises";
import { isAbsolute, relative, resolve, sep } from "node:path";
import { NotFoundError, type Store } from "./store.js";

const missing = (e: unknown) => (e as { code?: string }).code === "ENOENT";

/** A dataset in the folder dir */
export const fileStore = (dir: string): Store => {
  const root = resolve(dir);
  // The file of key, which must stay inside dir
  const file = (key: string) => {
    const path = resolve(root, key);
    const inside = relative(root, path);
    if (inside === "" || inside === ".." || inside.startsWith(".." + sep) || isAbsolute(inside))
      throw new Error(`not a key under ${dir}: ${JSON.stringify(key)}`);
    return path;
  };
  return {
    id: `file:${root}`,
    text: async (key) =>
      readFile(file(key), "utf8").catch((e) => (missing(e) ? null : Promise.reject(e))),
    size: async (key) =>
      stat(file(key)).then(
        (s) => s.size,
        (e) => (missing(e) ? null : Promise.reject(e)),
      ),
    range: async (key, offset, length) => {
      const handle = await open(file(key)).catch((e) =>
        Promise.reject(missing(e) ? new NotFoundError(key) : e),
      );
      try {
        const buffer = new Uint8Array(length);
        const { bytesRead } = await handle.read(buffer, 0, length, offset);
        return buffer.buffer.slice(0, bytesRead);
      } finally {
        await handle.close();
      }
    },
  };
};

import { open as openVersion, tableNames, tableFiles, keyOf, type DataFile } from "./repo.js";
import { httpStore } from "./store.js";
import { dirname, join } from "node:path";
import { mkdir, rename, writeFile, rm } from "node:fs/promises";
import { createWriteStream } from "node:fs";
import { pipeline } from "node:stream/promises";
import { Readable } from "node:stream";
import { setTimeout as sleep } from "node:timers/promises";

/** Copy one snapshot, including every metadata object used to resolve it.
 * Commit the original descriptor and then the list only after all downloads succeed. */
export async function mirror(
  url: string,
  folder: string,
  options: { fetch?: typeof fetch; intervalMs?: number } = {},
) {
  const request = options.fetch ?? fetch;
  let next = 0;
  const paced: typeof fetch = async (input, init) => {
    const wait = Math.max(next - Date.now(), 0);
    next = Date.now() + wait + (options.intervalMs ?? 250);
    if (wait) await sleep(wait);
    return request(input, { ...init, redirect: "error" });
  };
  const remote = httpStore(url, { fetch: paced });
  const descriptors = new Map<string, string>();
  const write = async (key: string, bytes: string | Uint8Array) => {
    const dest = join(folder, keyOf(key, "mirror"));
    await mkdir(dirname(dest), { recursive: true });
    await writeFile(dest + ".part", bytes);
    await rename(dest + ".part", dest);
  };
  const v = await openVersion({
    ...remote,
    text: async (key) => {
      const text = await remote.text(key);
      if (text === null) return null;
      if (key.startsWith("rest/")) await write(key, text);
      else descriptors.set(key, text);
      return text;
    },
    range: async (key, offset, length) => {
      const b = await remote.range(key, offset, length);
      if (offset !== 0 || b.byteLength !== length) throw new Error("Incomplete metadata " + key);
      await write(key, new Uint8Array(b));
      return b;
    },
  });
  const entries = new Map<string, number>();
  function add(key: string, size: number) {
    keyOf(key, "mirror");
    if (
      !Number.isSafeInteger(size) ||
      size < 0 ||
      key.includes(":") ||
      !key.match(/^(tables|assets|profiles)\//)
    )
      throw new Error("Invalid mirror object " + key);
    if (entries.has(key) && entries.get(key) !== size) throw new Error("Inconsistent size " + key);
    entries.set(key, size);
  }
  for (const name of tableNames(v)) {
    for (const f of tableFiles(v, name) ?? []) {
      add(f.key, f.bytes);
      if (f.deletes) add(f.deletes.key, f.deletes.bytes);
    }
  }
  for (const r of v.manifest.resources) {
    if (!r["fdl:files"] && r.type !== "table" && typeof r.path === "string")
      add(r.path, Number(r.bytes));
    const profile = r["fdl:profile"] as { path: string; bytes: number } | undefined;
    if (profile) add(profile.path, profile.bytes);
  }
  const queue = [...entries];
  const local = fileStore(folder);
  async function lane() {
    for (let pair = queue.pop(); pair; pair = queue.pop()) {
      const [key, bytes] = pair;
      if ((await local.size(key)) === bytes) continue;
      const dest = join(folder, key);
      await mkdir(dirname(dest), { recursive: true });
      for (let attempt = 0; attempt < 5; attempt++) {
        try {
          const response = await paced(new URL(key, url));
          if (!response.ok || !response.body) throw new Error("Missing " + key);
          await pipeline(
            Readable.fromWeb(response.body as Parameters<typeof Readable.fromWeb>[0]),
            createWriteStream(dest + ".part"),
          );
          if ((await stat(dest + ".part")).size !== bytes) throw new Error("Wrong size " + key);
          await rename(dest + ".part", dest);
          break;
        } catch (e) {
          await rm(dest + ".part", { force: true });
          if (attempt === 4) throw e;
          await sleep((options.intervalMs ?? 250) * 8 * 2 ** attempt);
        }
      }
    }
  }
  await Promise.all(Array.from({ length: 8 }, lane));
  for (const [key, text] of [...descriptors].reverse()) await write(key, text);
  return { commit: v.commit, files: entries.size };
}

/** A DuckDB relation over local files. Row numbers restart for every Parquet file. */
export function parquetRelation(folder: string, files: DataFile[]) {
  if (!files.length) throw new Error("Expected at least one file");
  const quote = (key: string) =>
    "'" + join(folder, keyOf(key, "mirror")).replaceAll("'", "''") + "'";
  const plain = files.filter((f) => !f.deletes && !f.deleted);
  const parts = plain.length
    ? [
        "SELECT * FROM read_parquet([" +
          plain.map((f) => quote(f.key)).join(",") +
          "],hive_partitioning=false)",
      ]
    : [];
  for (const f of files) {
    if (!f.deletes && !f.deleted) continue;
    const positions = f.deletes
      ? `SELECT pos FROM read_parquet(${quote(f.deletes.key)})`
      : [...(f.deleted ?? [])].join(",");
    parts.push(
      `SELECT * EXCLUDE(file_row_number) FROM read_parquet(${quote(f.key)},file_row_number=true,hive_partitioning=false)` +
        (positions ? ` WHERE file_row_number NOT IN (${positions})` : ""),
    );
  }
  return "(" + parts.join(" UNION ALL BY NAME ") + ")";
}
