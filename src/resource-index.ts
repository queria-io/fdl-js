import { icebergDataSource } from "icebird";
import { FdlError, type Resource } from "./repo.js";
import type { openCatalog } from "./resolver.js";

export async function lookupFile(
  catalog: (signal?: AbortSignal) => ReturnType<typeof openCatalog>,
  name: string,
  signal?: AbortSignal,
): Promise<Resource | undefined> {
  if (/[\\\p{Cc}]/u.test(name) || name.split("/").some((p) => !p || p === "." || p === ".."))
    throw new FdlError("invalid resource name: " + name);
  const resolver = (await catalog(signal)).session(signal);
  const metadata = await resolver.load("fdl.resources");
  const source = await icebergDataSource({ tableUrl: metadata.location, metadata, resolver });
  // Supply a literal predicate directly. Logical names may contain quotes,
  // slashes and other characters with meaning in SQL or a URL.
  const span = { positionStart: 0, positionEnd: 0 };
  const columns = ["name", "path", "hash", "bytes", "mediatype"];
  if (!columns.every((column) => source.columns.includes(column)))
    throw new FdlError("invalid fdl.resources schema");
  const scan = source.scan({
    columns,
    where: {
      ...span,
      type: "binary",
      op: "=",
      left: { ...span, type: "identifier", name: "name" },
      right: { ...span, type: "literal", value: name },
    },
    limit: 2,
    signal,
  });
  let match: Resource | undefined;
  for await (const { cells } of scan.rows()) {
    if ((await cells.name()) !== name) continue;
    if (match) throw new FdlError("ambiguous resource: " + name);
    const [path, hash, size, media] = await Promise.all([
      cells.path(),
      cells.hash(),
      cells.bytes(),
      cells.mediatype(),
    ]);
    if (typeof path !== "string" || typeof media !== "string" || !media || /\p{Cc}/u.test(media))
      throw new FdlError("invalid file resource: " + name);
    match = { name, path, hash, bytes: typeof size === "bigint" ? Number(size) : size };
  }
  signal?.throwIfAborted();
  return match;
}
