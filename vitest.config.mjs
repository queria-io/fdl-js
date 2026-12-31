import { fileURLToPath } from "node:url";
import { linkedModules } from "./scripts/link.mjs";

// Use the same Icebird adapter as the published package without writing into src.
const modules = new Map(
  [...linkedModules()].map(([name, source]) => [
    fileURLToPath(new URL("./src/" + name, import.meta.url)),
    source,
  ]),
);
export default {
  plugins: [
    {
      name: "icebird-scan",
      resolveId(id, importer) {
        if (!importer || !id.startsWith("./linked")) return;
        const full = importer.slice(0, importer.lastIndexOf("/") + 1) + id.slice(2);
        if (modules.has(full)) return full;
      },
      load(id) {
        return modules.get(id);
      },
    },
  ],
};
