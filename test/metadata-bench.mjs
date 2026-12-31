// Bundle this module after pnpm build. Run on a clean connection for each pair.
import { connect } from "../dist/index.js";

const land = 'SELECT point_id,year,current_price FROM "real_estate.land_prices"';
const queries = [
  'SELECT lg_code,prefecture,city FROM "main.mart_lg_code" LIMIT 3000',
  land + " LIMIT 100",
  land + " WHERE year = 2026 LIMIT 100",
  land + " LIMIT 100 OFFSET 20480",
];

export async function measure(i, prefetchMetadata) {
  if (!Number.isInteger(i) || !queries[i]) throw new Error("Invalid case");
  const url = "https://data.queria.io/datasets/queria/" + (i ? "reinfolib/" : "lg_code/");
  let calls = 0,
    bytes = 0,
    active = 0,
    peak = 0;
  async function counted(path, init) {
    if (!path.startsWith(url)) throw new Error("Unexpected destination");
    const meta =
      path.includes("/catalog/") || (path.includes("/tables/") && path.includes("/rest/"));
    calls++;
    if (meta) peak = Math.max(peak, ++active);
    const response = await fetch(path, { ...init, cache: "no-store" });
    if (!response.ok) throw new Error("HTTP " + response.status);
    if (init?.method === "HEAD") return response;
    const body = await response.arrayBuffer();
    bytes += body.byteLength;
    if (meta) active--;
    return new Response(body, { status: response.status, headers: response.headers });
  }
  let start = performance.now();
  const db = await connect(url, {
    version: i ? "1.4.2" : "1.2.0",
    fetch: counted,
    prefetchMetadata,
  });
  const setup = Math.round(performance.now() - start);
  const passes = [];
  for (let pass = 0; pass < 2; pass++) {
    const t = performance.now();
    const rows = await (await db.query(queries[i])).toArray();
    const ms = Math.round(performance.now() - start),
      query = Math.round(performance.now() - t);
    const json = JSON.stringify(rows, (_, v) => (typeof v === "bigint" ? String(v) : v));
    const digest = Array.from(
      new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(json))),
      (b) => b.toString(16).padStart(2, "0"),
    ).join("");
    passes.push({ n: rows.length, digest, ms, query, calls, bytes, peak });
    calls = bytes = peak = 0;
    start = performance.now();
  }
  return { i, prefetchMetadata, commit: db.commit, setup, passes };
}
