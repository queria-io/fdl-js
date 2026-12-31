// Optional network check. The digests are of ordered DuckDB results in SELECT order.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { connect } from "../dist/index.js";

const { sources, queries } = JSON.parse(
  readFileSync(new URL("./live-performance.json", import.meta.url)),
);
const root = "https://data.queria.io/datasets/queria/";
for (const test of queries) {
  let requests = 0,
    bytes = 0;
  async function counted(url, init) {
    assert(url.startsWith(root));
    requests++;
    const response = await fetch(url, init);
    if (init.method === "HEAD" || !response.ok) return response;
    const data = await response.arrayBuffer();
    bytes += data.byteLength;
    return new Response(data, { status: response.status, headers: response.headers });
  }
  const signal = AbortSignal.timeout(60000);
  const inputs = Object.fromEntries(
    Object.entries(sources).map(([k, s]) => [
      k,
      { url: root + s.name + "/", version: s.version, fetch: counted },
    ]),
  );
  const multi = test.name === "national";
  const db = multi
    ? await connect(inputs, { signal })
    : await connect(inputs.l.url, { ...inputs.l, signal });
  for (const [key, source] of Object.entries(multi ? db.datasets : { l: db }))
    assert.equal(source.commit, sources[key].commit);
  console.log(test.name, "connect", { requests, bytes });
  for (const pass of ["cold", "warm"]) {
    requests = bytes = 0;
    const start = performance.now();
    const rows = await (await db.query(test.sql, { signal })).toArray();
    const ms = Math.round(performance.now() - start);
    console.log(test.name, pass, { ms, requests, bytes });
    const json = JSON.stringify(rows, (_, v) => {
      if (typeof v !== "bigint") return v;
      assert(Number.isSafeInteger(Number(v)));
      return Number(v);
    });
    assert.equal(createHash("sha256").update(json).digest("hex"), test.sha256, test.name);
    assert(requests <= (pass === "cold" ? test.requests : 0), "request budget exceeded");
    assert(bytes <= (pass === "cold" ? test.bytes : 0), "response byte budget exceeded");
  }
}
