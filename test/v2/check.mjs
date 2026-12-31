import { connect, connectCatalog } from "@queria-io/fdl";
import files from "./files.mjs";

const root = "https://example.org/lake/";
const bytes = (key) => Uint8Array.from(atob(files[key]), (c) => c.charCodeAt(0));
const json = (key) => JSON.parse(new TextDecoder().decode(bytes(key)));
function assert(ok, message) {
  if (!ok) throw new Error(message);
}
const normalize = (x) => JSON.stringify(x, (_, v) => (typeof v === "bigint" ? Number(v) : v));

export async function check() {
  const { queries } = json("reference.json");
  const first = json("first.json").resources[0];
  const second = json("datapackage.json").resources.find(
    (r) => r["fdl:commit"] !== first["fdl:commit"],
  );
  const calls = [];
  let updated = false;
  async function fetch(url, init = {}) {
    assert(url.startsWith(root), "Unexpected origin");
    const key = url.slice(root.length);
    calls.push(key);
    const path = key === "datapackage.json" && !updated ? "first.json" : key;
    if (!Object.hasOwn(files, path)) return new Response(null, { status: 404 });
    const data = bytes(path);
    if (init.method === "HEAD")
      return new Response(null, { headers: { "content-length": String(data.length) } });
    const range = /^bytes=(\d+)-(\d+)$/.exec(new Headers(init.headers).get("range") ?? "");
    if (!range) return new Response(data);
    return new Response(data.slice(+range[1], +range[2] + 1), {
      status: 206,
      headers: { "content-range": `bytes ${range[1]}-${range[2]}/${data.length}` },
    });
  }
  const original = await connect(root, { fetch });
  assert(original.commit === first["fdl:commit"], "initial latest");
  await (await original.query(queries[0].sql)).toArray();
  updated = true;
  const summaries = {};
  let comparisons = 0;
  async function verify(label, db, expected) {
    const release = expected === "first" ? first : second;
    assert(db.commit === release["fdl:commit"], label + " commit");
    const start = calls.length;
    for (const q of queries) {
      const result = await db.query(q.sql);
      const rows = await result.toArray();
      assert(
        normalize(rows) === normalize(q[expected]),
        label + " " + q.sql + " got " + normalize(rows) + " expected " + normalize(q[expected]),
      );
      if (q.sql.includes("main.blank"))
        assert(normalize(result.columns) === '["n"]', "empty schema");
      if (q.sql.includes(" JOIN ")) summaries[label] = rows;
      comparisons++;
    }
    for (const key of calls.slice(start)) {
      assert(!key.startsWith("datapackage"), "metadata fetched during query");
      if (/^(rest|catalog)\//.test(key)) assert(key.split("/")[1] === db.commit, "mixed commits");
    }
  }
  await verify("original", original, "first");
  const latest = await connect(root, { fetch });
  await verify("latest", latest, "second");
  await verify("explicit", await connect(root, { fetch, version: first["fdl:version"] }), "first");
  await verify("commit", await connect(root, { fetch, version: first["fdl:commit"] }), "first");
  const start = calls.length;
  await verify("direct", await connectCatalog(original.catalogUrl, { fetch }), "first");
  assert(
    calls.slice(start).every((k) => !k.startsWith("datapackage")),
    "direct catalog required FDL metadata",
  );
  for (const db of [original, latest]) {
    const desc = await db.describe();
    const tables = desc.resources.filter((r) => r.type === "table");
    assert(
      tables.length === 3 && tables.every((r) => !("path" in r) && !("fdl:files" in r)),
      "unexpected table layout",
    );
  }
  let rejected = false;
  try {
    await (await latest.query('SELECT * FROM "main.missing"')).toArray();
  } catch (e) {
    rejected = String(e).includes("404");
  }
  assert(rejected, "missing table must fail");
  return JSON.parse(
    normalize({
      versions: [original.version, latest.version],
      comparisons,
      requests: calls.length,
      summaries,
    }),
  );
}
