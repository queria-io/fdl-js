// Node 24 and OpenSSL 3+. Run after pnpm build.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { once } from "node:events";
import { copyFile, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:https";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setDefaultCACertificates } from "node:tls";
import { openPackage, readRows } from "../dist/index.js";
import { openLocalPackage } from "../dist/node.js";

const source = process.argv[2];
assert(source, "Pass the directory containing datapackage.json and data.parquet");
const dir = await mkdtemp(join(tmpdir(), "fdl-verify-"));
const path = join(dir, "datapackage.json");
const file = join(dir, "data.parquet");
const options = { publisher: "example.org", alias: "sample", trustInitial: true };

async function check(result, label) {
  const rows = await readRows(result.parquet);
  assert.equal(rows.length, 124505);
  assert(rows.every((row) => Object.keys(row).length === 15));
  assert(rows.some((row) => row.postal_code === "0010000"));
  console.log(label, "124505 rows, 15 columns, found 0010000");
  return rows;
}

try {
  for (const name of ["datapackage.json", "data.parquet"])
    await copyFile(join(source, name), join(dir, name));
  const local = await openLocalPackage(path, options);
  const rows = await check(local, "local");
  if (local.version === undefined) {
    await writeFile(path, JSON.stringify({ ...local.descriptor, version: "1.0.0" }));
    console.log("Added version 1.0.0 to the temporary descriptor for HTTPS");
  }
  execFileSync(
    "openssl",
    [
      "req",
      "-x509",
      "-newkey",
      "rsa:2048",
      "-nodes",
      "-days",
      "1",
      "-subj",
      "/CN=localhost",
      "-addext",
      "subjectAltName=IP:127.0.0.1",
      "-keyout",
      "key.pem",
      "-out",
      "cert.pem",
    ],
    { cwd: dir, stdio: "ignore" },
  );
  const cert = await readFile(join(dir, "cert.pem"), "utf8");
  setDefaultCACertificates([cert]);
  const server = createServer(
    { cert, key: await readFile(join(dir, "key.pem")) },
    async (req, res) => {
      if (req.url === "/datapackage.json") res.end(await readFile(path));
      else if (req.url === "/data.parquet") res.end(await readFile(file));
      else res.writeHead(404).end();
    },
  );
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  try {
    const url = "https://127.0.0.1:" + server.address().port + "/datapackage.json";
    const remote = await openPackage(url, options);
    assert.deepEqual(await check(remote, "HTTPS"), rows);
    const bytes = await readFile(file);
    bytes[0] ^= 1;
    await writeFile(file, bytes);
    const pinned = {
      alias: options.alias,
      publisher: options.publisher,
      descriptorHash: remote.descriptorHash,
    };
    await assert.rejects(openPackage(url, pinned), {
      code: "integrity",
      message: "Resource hash mismatch",
    });
    await assert.rejects(openLocalPackage(path, pinned), {
      code: "integrity",
      message: "Resource hash mismatch",
    });
    console.log("All rows identical. Both readers rejected a one-byte change (integrity).");
  } finally {
    server.close();
  }
} finally {
  await rm(dir, { recursive: true, force: true });
}
