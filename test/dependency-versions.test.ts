import { readFileSync } from "node:fs";
import { expect, it } from "vitest";
import { projectSources } from "../src/project.js";
import { FdlError } from "../src/repo.js";

// Keep this fixture identical to tests/dependency-versions.json in the CLI.
const cases = JSON.parse(
  readFileSync(new URL("./dependency-versions.json", import.meta.url), "utf8"),
) as {
  versions: string[];
  accepted: Record<string, string[]>;
  rejected: string[];
};
const url = "https://data.queria.io/datasets/example/sales/";
const declarations = (version: string) => ["example/sales@" + version, { url, version }];
function locked(requested: unknown, version: string) {
  const sales = {
    requested,
    url,
    version,
    id: "019a0000-0000-7000-8000-000000000001",
    commit: "019a0000-0000-7000-8000-000000000002",
    hash: "sha256:" + "0".repeat(64),
  };
  return { lockfileVersion: 2, dependencies: { sales } };
}
it.each(Object.entries(cases.accepted))(
  "checks stored range %s against release candidates",
  (term, expected) => {
    for (const requested of declarations(term)) {
      const pkg = { dependencies: { sales: requested } };
      expect(projectSources({ package: pkg }).sources.sales).toEqual({ url, version: term });
      for (const version of cases.versions) {
        const open = () => projectSources({ package: pkg, lock: locked(requested, version) });
        if (expected.includes(version)) expect(open().sources.sales.version).toBe(version);
        else expect(open).toThrow(FdlError);
      }
    }
  },
);
it.each(cases.rejected)("rejects non-portable dependency %j in source and lock", (term) => {
  for (const requested of declarations(term)) {
    expect(() => projectSources({ package: { dependencies: { sales: requested } } })).toThrow(
      FdlError,
    );
    expect(() => projectSources({ lock: locked(requested, "1.0.0") })).toThrow(FdlError);
  }
});
