# @queria-io/fdl

Run read-only SQL over a version of an [FDL](https://github.com/queria-io/fdl) package. Icebird reads Iceberg tables and Squirreling executes SQL in JavaScript. The SDK does not require a database server or DuckDB-Wasm.

## Query a snapshot

Replace the illustrative URL with an FDL v2 package root. The [runnable example](test/v2/README.md) supplies the same tables locally.

```ts
import { connect, connectCatalog } from "@queria-io/fdl";

const db = await connect("https://example.org/lake/", { version: "1.0.0" });
const result = await db.query(`
  SELECT s.region, SUM(t.amount) AS total, COUNT(*) AS orders
  FROM "main.sales" t JOIN "main.shops" s ON t.shop_id = s.id
  WHERE t.amount >= 10
  GROUP BY s.region ORDER BY total DESC LIMIT 2
`);
console.log(db.version, db.commit, await result.toArray());

// Save db.catalogUrl to reopen this snapshot without checking the release list.
const pinned = await connectCatalog(db.catalogUrl);
console.log(await (await pinned.query('SELECT n FROM "main.blank"')).toArray());
```

Quote each schema and table together. All tables use one commit. A connection opened without a version stays on its original release when a newer release appears. Reconnect to refresh. Direct catalog access requires a trusted FDL URL ending in `/rest/<commit>` and skips release status and package hash checks.

Consume a result once with `toArray()`, `toColumns()` or `for await (const batch of result.batches())`. SQL support follows Squirreling. Exact comparisons use integer decimals and epoch microseconds. Projected decimals are fixed-point strings and projected timestamps are JavaScript Dates with millisecond precision. A query that uses a decimal column, or compares, groups or sorts by a timestamp column, is a single SELECT. It may join tables ON a condition when it names its columns (no `*`, no USING) and no other joined table has a column of the same name. A timestamp column that the outermost SELECT only lists has no such limit. Unsupported operations on exact columns, including SUM and AVG, throw. Integer columns may return bigint.

Reuse the connection for repeated queries. Each pinned dataset reader retains table metadata, Avro objects and up to 4 MiB (1,024 entries) of other byte ranges in memory. SQL runs again on each call. Use a separate connection per user and reopen when permissions or credentials change. In Workers, reuse the connection within one request.

By default each requested range is read separately. To trade extra bytes for fewer requests, use `connect(url, { coalesceRanges: true })` or `connectCatalog(url, { coalesceRanges: true })`. For multiple packages set the option on each source that should use it. Only concurrent reads on the same Parquet file handle can combine. Sequential reads and Icebird's Bloom filter policy stay unchanged.

For repeated pages on the same connection, try `connect(url, { sortCacheBytes: 32 * 1024 * 1024 })`. This also works with `connectCatalog` or per source. The default is zero. Each pinned reader keeps one completed index of decoded keys and stable ranks for both directions. Sorting another column or table can replace it. Equal keys keep scan order. Building the index can slow the first page and increase peak memory. The budget estimates retained index size, including string content. It does not cap process memory or temporary allocations.

Use a single table with a known live row count, plain columns or `*`, one unqualified int, long or string sort key and `LIMIT` from 1 to 4096 with optional `OFFSET`. An optional WHERE can compare a single unqualified string, int or long column to a matching literal with `=`, `<>`, `!=`, `<`, `<=`, `>` or `>=`. For example, use `SELECT * FROM "main.items" WHERE region = '13' ORDER BY id LIMIT 100 OFFSET 100`. Changing or clearing the condition builds a new index. Icebird prunes candidate ranges using the predicate. Ranking and page reads replay the same predicate and deferred column list so row positions refer to the same candidates even when the projection changes. The reader checks the predicate on candidates before ranking. The budget check uses the full row count. With a filter the reader grows the index as Icebird returns candidate batches. Unsupported queries and over-budget indexes use the regular SQL path. The reader still fetches missing display data. Range coalescing is independent.

For private packages pass `{ token, fetch }` as needed. Use HTTPS. The injected fetch receives an absolute URL and RequestInit. Preserve authorization, manual redirects, HEAD and Range requests. Connections use these options for package, catalog and data reads. Configure a separately instantiated Iceberg client independently.

## Cancel a read

Pass a signal to the operation you want to stop. For example, cancel an old filter selection while keeping the connection open for the next one.

```ts
const controller = new AbortController();
const pending = db.query(sql, { signal: controller.signal }).then((result) => result.toArray());
// In the selection change handler
controller.abort();
try {
  await pending;
} catch (error) {
  if (!controller.signal.aborted) throw error;
}
```

The query signal remains active through result consumption, including batches, manifests, deletes and Parquet ranges. Forward `init.signal` when injecting a custom fetch. A transport that ignores the signal can continue transferring data. Synchronous decoding can finish before cancellation is observed.

`versions`, `resolve`, `connect`, `connectCatalog`, `describe` and `dependencies` also accept `{ signal }`. A connection signal applies only to setup. For multiple packages, pass it as the second argument to `connect(sources, { signal })` or on an individual source.

## Join datasets

Pass a map to `connect`. Use a quoted `"alias.namespace.table"` for each table. This example counts municipality codes that have an address record.

```ts
import { connect } from "@queria-io/fdl";

const root = "https://data.queria.io/datasets/queria/";
const db = await connect({
  lg: { url: root + "lg_code/", version: "1.2.0" },
  addr: { url: root + "address_br/", version: "1.3.0" },
});
console.log(db.datasets.lg.commit, db.datasets.addr.commit);
const result = await db.query(`
  SELECT COUNT(*) AS n
  FROM "lg.main.mart_lg_code" l
  JOIN "addr.addresses.prefectures" p ON l.pref_code = p.prefecture_code
  JOIN "addr.addresses.cities" c ON l.lg_code = c.local_government_code
`);
console.log(await result.toArray()); // [{ n: 1918 }]
```

Aliases are case-sensitive and use ASCII letters, numbers and underscores, with a letter or underscore first. The connection opens all configured sources concurrently and pins each independently. Reuse the same source object under two aliases to share one resolution and reader. Pass token and fetch per source. SQL only loads referenced tables. The same precision and result rules apply as for one package.

### Use the direct dependencies of a trusted package

```ts
import { connect, resolve } from "@queria-io/fdl";

// The example parent manifest declares direct dependencies named codes and addresses.
const parent = await resolve("https://example.org/report/", { version: "1.0.0" });
const db = await connect({
  lg: { from: parent, dependency: "codes" },
  addr: { from: parent, dependency: "addresses" },
});
// Use the same SQL as above.
```

You can mix URL and dependency entries. The parent can also be a single-package connection. Only the requested direct pins are opened. Each must have a published HTTP(S) release matching the commit, version, declared manifest hash and dataset ID when available. The upstream description is hash-verified only when fetched. A legacy parent without a readable v2 description needs explicit URL entries.

Only follow dependencies from publishers you trust. To restrict the destination, supply `trustedRoot` with the exact expected dataset root. This is required with a dependency-specific token or fetch, for example `{ from: parent, dependency: "codes", trustedRoot: "https://example.org/codes/", token }`. Parent credentials are never inherited.

## Resolve a package

Install with `npm install @queria-io/fdl`. Version 0.36.0 removes the low-level readers from 0.35.0. Applications that still use them should pin `npm install --save-exact @queria-io/fdl@0.35.0` before updating dependencies.

```ts
import { resolve, versions } from "@queria-io/fdl";

const url = "https://example.org/lake/";
const dataset = await resolve(url, {
  version: "^1.0",
});
console.log(dataset.version, dataset.commit, dataset.catalogUrl);

const metadata = await dataset.describe();
console.log(metadata.name, metadata.resources);

// Only request the full release history when needed.
console.log(await versions(url));
```

Pass an HTTP(S) dataset root without credentials, query or fragment. Omit `version` for the latest available release. Select a numeric release (`1.4.2`), a UUIDv7 commit, or a range. Supported ranges include `*`, `^1.4`, `~1.4`, `=1.4.2` and comparisons joined by commas or spaces (`>=1.4.0, <2`). The highest available matching version wins. For example, `^0.3.1` stops before 0.4.0. Explicitly selecting an expired or withdrawn release throws `ExpiredError`. An unlisted commit must have a readable description and returns an undefined version.

Resolving a published release reads only `datapackage.json`. The SDK derives a candidate Iceberg URL ending in `/rest/<commit>` without probing the endpoint or reading tables. The handle also exposes `id` when available, `manifestUrl` and the declared `hash`. Calling `versions(url, { fetch, token })` separately makes one request and returns releases in catalog order, including expired and withdrawn entries. The first call to `describe()` or `dependencies()` loads the pinned description. Both methods reuse successful reads for the lifetime of the handle. Calls without a signal also share a pending request. Resolve again to check for updates or withdrawal. Descriptions use `datapackage-<commit>.json`.

For a listed release, the SDK checks the SHA-256 of the description bytes against the release entry before parsing JSON. A missing digest or mismatch prevents reading the description. This requires Web Crypto (HTTPS or localhost in browsers). Use a trusted source for the release list. An unlisted commit has no reference hash, so the SDK checks its metadata and exposes `hash` as undefined. The SDK never downloads data files for verification.

## Direct dependencies

```ts
const upstream = await dataset.dependencies();
for (const dependency of Object.values(upstream)) {
  if (dependency) console.log(dependency.name, dependency.version, dependency.catalogUrl);
}
```

Entries are keyed by their local names in the published manifest's `fdl:dependencies`. Each exposes the dataset ID, root URL, version, commit and declared hash. HTTP(S) pins include a candidate catalog URL. Local `file://` pins have no catalog URL and the SDK never opens local files. A package without data dependencies returns an empty object. External identifier definitions stay in the description.

The publisher has already locked these versions. The SDK reads the pins without fetching upstream packages, verifying their hashes or checking their current availability. To follow another level, validate the upstream HTTP(S) URL and call `resolve(dependency.url, { version: dependency.commit })` with that host's credentials.

## Read a table with an Iceberg client

Use a pinned catalog URL from `resolve()`. Install Icebird separately to call it directly.

```ts
import { icebergResolver, resolve } from "@queria-io/fdl";
import { icebergManifests } from "icebird";

const dataset = await resolve("https://data.queria.io/datasets/queria/reinfolib/", { version: "1.4.2" });
const resolver = await icebergResolver(dataset.catalogUrl);
const metadata = await resolver.load("real_estate.land_prices");
const manifests = await icebergManifests({ metadata, resolver });
```

The resolver accepts `token`, `fetch` and `signal`. It starts two speculative Avro reads alongside the table request. Set `prefetchMetadata: false` to disable this. SQL connections opt in with `connect(url, { prefetchMetadata: true })`, also per source in a join. Unusual layouts can cost two wasted requests. Large objects can require extra range reads. Iceberg metadata still determines the paths to use.

For an HTTP store with `id`, `text`, `size` and `range`, create one `const wrap = metadataCache()` per access policy and use `wrap(store)` for each request. The ID must uniquely identify the dataset and access scope. Ranges must stop at EOF. Only completed table definitions and Avro bytes are reused, for up to 30 seconds, 16 entries and 256 KiB per entry. An unidentified store passes through unchanged. Do not share private caches between users.

Alternatively pass the public catalog URL directly to Icebird.

```ts
import { restCatalogConnect, restCatalogLoadTable } from "icebird";

const catalog = await restCatalogConnect({ url: dataset.catalogUrl });
const table = await restCatalogLoadTable(catalog, { namespace: "real_estate", table: "land_prices" });
console.log(table.metadata.location);
```

## Migration and development

Import from the package root. Replace 0.35 file readers with SQL for relational queries. SQL does not expose physical row offsets. Use the v2 CLI layout described in the [reader design](design/package-reader.md). The [generic Icebird context experiment](experiments/sql/README.md) remains separate.

Run `pnpm install --frozen-lockfile`, `pnpm check`, `pnpm typecheck`, `pnpm test`, `pnpm test:v2` and `bash test/pack.sh`. The last command installs a packed copy in a temporary directory.

The offline suite checks request counts and response bytes for cold, repeated and changed filters. To check four queries against pinned public datasets, run `pnpm build && node test/live-performance.mjs`. This optional check needs network access. It validates ordered result digests and cold read budgets against the 0.36.0 baseline, then requires zero additional requests on repeat. Connection costs are reported separately. Timings are diagnostic because network latency varies.

## Staging a release

Run `Stage npm release` manually from `main`. Enter the base version as `X.Y.Z` without a suffix. Leave the commit blank to use the main commit at dispatch, or supply a full lowercase commit SHA from its history. The selected source must pass the current package export checks.

| Channel | Example base | Version staged |
| --- | --- | --- |
| `next` (default) | `0.37.0` | `0.37.0-next.0`, then `0.37.0-next.1` after publication |
| `latest` (explicit) | `0.37.0` | `0.37.0` |

The base must exceed all published stable versions. Each preview uses one more than the largest published `next.N` for that base. Pending approvals are absent from the published history. Finish or discard a pending stage before requesting another preview of the same base.

The workflow sets the version and tag in a temporary checkout, tests the packed SDK and stages that same tarball. No version bump commit is required. Check the source SHA, version and channel in the run summary before approving each publication separately on npm. Install a published preview with `npm install @queria-io/fdl@next`.
