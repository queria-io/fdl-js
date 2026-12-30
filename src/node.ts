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
      readFile(file(key), "utf8").catch((e) =>
        missing(e) || (e as NodeJS.ErrnoException).code === "EISDIR" ? null : Promise.reject(e),
      ),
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
