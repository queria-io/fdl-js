#!/usr/bin/env node
// fdl-js mirror <origin> <s3-url>: copy a dataset's default branch to a bucket of your own.
// Credentials and the endpoint come from AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY and AWS_ENDPOINT_URL
// (for R2: https://<account>.r2.cloudflarestorage.com), as the aws and fdl commands read them
import { mirror } from "./mirror.js";
import { s3Sink } from "./s3.js";

const USAGE = `usage: fdl-js mirror <origin URL> <s3://bucket/prefix/> [--per-minute N] [--prune]

  fdl-js mirror https://data.queria.io/datasets/queria/geocoder/ s3://my-bucket/datasets/queria/geocoder/

Copies the version the origin's default branch holds. Run it again to follow the origin: files that are
already there are skipped. --prune deletes files in the bucket that the copied version does not read.
Requests to the origin are limited to 200 a minute (--per-minute).`;

const flag = (args: string[], name: string) => {
  const at = args.indexOf(name);
  return at < 0 ? undefined : args[at + 1];
};

const main = async (args: string[]) => {
  const [command, origin, target] = args;
  const dest = target ? /^s3:\/\/([^/]+)\/(.*)$/.exec(target) : null;
  if (command !== "mirror" || !origin || !dest) {
    console.error(USAGE);
    return 2;
  }
  const env = process.env;
  const need = ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_ENDPOINT_URL"].filter(
    (k) => !env[k],
  );
  if (need.length > 0) {
    console.error(`set ${need.join(", ")}`);
    return 2;
  }
  const prefix = dest[2]!;
  const sink = s3Sink({
    endpoint: env.AWS_ENDPOINT_URL!,
    bucket: dest[1]!,
    prefix: prefix === "" || prefix.endsWith("/") ? prefix : `${prefix}/`,
    accessKeyId: env.AWS_ACCESS_KEY_ID!,
    secretAccessKey: env.AWS_SECRET_ACCESS_KEY!,
    region: env.AWS_REGION ?? "auto",
  });
  const perMinute = Number(flag(args, "--per-minute") ?? 200);
  if (!Number.isFinite(perMinute) || perMinute <= 0) {
    console.error("--per-minute takes a positive number");
    return 2;
  }
  const result = await mirror(origin, sink, {
    perMinute,
    prune: args.includes("--prune"),
    log: console.error,
  });
  console.log(
    `version ${result.version}: copied ${result.copied.length} files, ${result.skipped} data files were already there, deleted ${result.deleted.length}`,
  );
  return 0;
};

main(process.argv.slice(2)).then(
  (code) => process.exit(code),
  (e: unknown) => {
    console.error(e instanceof Error ? e.message : e);
    process.exit(1);
  },
);
