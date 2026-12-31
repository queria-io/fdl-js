// Icebird 0.10.10 hardcodes parquetScan. Until it accepts a scan hook,
// link two local copies with redirected imports. Never edit node_modules.
import { readFileSync, writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";

export function linkedModules() {
  const root = dirname(fileURLToPath(import.meta.resolve("icebird")));
  const read = (path) => readFileSync(join(root, path), "utf8");
  if (JSON.parse(read("../package.json")).version !== "0.10.10")
    throw Error("Review Icebird scan adapter before upgrading");
  const license = "/* Icebird (Hyperparam)\n" + read("../LICENSE") + "\n*/\n";
  function redirect(source, from, to) {
    if (source.split(from).length !== 2) throw Error("Review Icebird scan adapter: " + from);
    return license + source.replace(from, to);
  }
  const source = read("sql/icebergDataSource.js")
    .replaceAll("from '../", "from 'icebird/src/")
    .replaceAll("from './", "from 'icebird/src/sql/");
  const reader = read("read.js").replaceAll("from './", "from 'icebird/src/");
  return new Map([
    ["linked.js", redirect(source, "from 'icebird/src/read.js'", "from './linked-read.js'")],
    [
      "linked-read.js",
      redirect(
        reader,
        "parquetScan, parquetSchema } from 'hyparquet'",
        "parquetSchema } from 'hyparquet'\nimport { parquetScan } from './ranges.js'",
      ),
    ],
  ]);
}

if (process.argv[1] === fileURLToPath(import.meta.url))
  for (const [name, source] of linkedModules()) writeFileSync(join("dist", name), source);
