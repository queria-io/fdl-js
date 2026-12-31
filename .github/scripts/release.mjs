import { readFileSync, writeFileSync } from "node:fs";

const stable = /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$/;

export function releaseVersion(base, channel, history) {
  if (!["next", "latest"].includes(channel)) throw new Error("Select next or latest");
  const parts = base.split(".").map(Number);
  if (!stable.test(base) || !parts.every(Number.isSafeInteger))
    throw new Error("Expected a numeric X.Y.Z release version");
  if (!Array.isArray(history) || !history.length || !history.every((v) => typeof v === "string"))
    throw new Error("Missing npm version history");

  const prefix = base + "-next.";
  let next = 0;
  for (const version of history) {
    if (stable.test(version)) {
      const [a, b, c] = version.split(".").map(Number);
      if ((a - parts[0] || b - parts[1] || c - parts[2]) >= 0)
        throw new Error("Choose a version above the published stable releases");
    }
    if (version.startsWith(prefix)) {
      const suffix = version.slice(prefix.length);
      if (/^(0|[1-9]\d*)$/.test(suffix)) next = Math.max(next, Number(suffix) + 1);
    }
  }
  if (channel === "latest") return base;
  if (!Number.isSafeInteger(next)) throw new Error("Preview counter overflow");
  return prefix + next;
}

if (import.meta.main) {
  const historyFile = process.argv[2];
  const { BASE_VERSION, CHANNEL } = process.env;
  const pkg = JSON.parse(readFileSync("package.json", "utf8"));
  if (pkg.name !== "@queria-io/fdl" || pkg.publishConfig?.access !== "public")
    throw new Error("Unexpected npm package or access");
  pkg.version = releaseVersion(
    BASE_VERSION,
    CHANNEL,
    JSON.parse(readFileSync(historyFile, "utf8")),
  );
  pkg.publishConfig.tag = CHANNEL;
  writeFileSync("package.json", JSON.stringify(pkg, null, 2) + "\n");
  console.log(pkg.version);
}
