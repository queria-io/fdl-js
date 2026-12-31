import { readFileSync, readdirSync, writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { join } from "node:path";
const base = fileURLToPath(new URL("./fixture/", import.meta.url));
const files = {};
for (const key of readdirSync(base, { recursive: true })) {
  if (
    !/^(?:datapackage.*\.json|first\.json|reference\.json|rest\/.*\/(?:config|tables\/[^/]+)|catalog\/.*\.(?:avro|puffin)|tables\/.*\.parquet)$/.test(
      key,
    )
  )
    continue;
  files[key] = readFileSync(join(base, key)).toString("base64");
}
writeFileSync(
  new URL("./files.mjs", import.meta.url),
  "export default " + JSON.stringify(files) + ";\n",
);
