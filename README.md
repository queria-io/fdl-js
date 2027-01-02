# @queria-io/fdl

[日本語](https://github.com/queria-io/fdl-js/blob/main/README.ja.md) · [Queria guide](https://docs.queria.io/en/connection/fdl-js)

Run read-only SQL on versioned [FDL](https://github.com/queria-io/fdl) datasets from Node.js, browsers or Cloudflare Workers. Icebird reads Iceberg tables and Squirreling runs SQL in JavaScript. No database server or DuckDB-Wasm is required.

## Package format for this branch

A single [release history](https://github.com/queria-io/fdl/pull/273) can contain both formats. The SDK reads each release number from `fdl:version` when present and from `name` otherwise. After 2.0.0 appears, `version: "^1"` still selects the highest active 1.x release. Missing, withdrawn or expired pins fail without switching versions.

`resolve()` reads the release list. `connect()` also downloads and verifies the pinned description before opening a catalog. A package of files or dependencies alone has no REST requirement. For an example without any network requests, run `pnpm test:v2` with the [bundled packages](test/v2/README.md).

For a package without tables, `resolve()` still returns a candidate `catalogUrl`. After reading its manifest, `connect()` omits this property on single connections and individual entries in `datasets`. Bearer tokens require HTTPS or local HTTP development on `localhost`, `127.0.0.1` or `[::1]`.

## Open packages by name (development build)

The development build accepts `await connect("queria/calendar@1.2.1")` and `await connect({ dates: "queria/calendar@1.2.1", codes: "queria/lg_code@1.2.0" })`. Package names go to Queria by default. For private hosts, pass `{ registry: "https://example.org/packages/" }` as the second argument. Direct URLs always use their own host. The examples below use published 0.37.1 with URLs.

## Open project dependencies (development build)

Import a source `datapackage.json` and an `fdl-lock.json` with `lockfileVersion: 2`. The example assumes `"dates": { "url": "https://data.queria.io/datasets/queria/calendar/", "version": "^1.2.1" }` under `dependencies` and its matching lock.

Existing format 1 locks work without rewriting. The SDK checks the saved manifest path and any catalog URL against the pinned release.

```js
import { connect } from "@queria-io/fdl";
import pkg from "./datapackage.json" with { type: "json" };
import lock from "./fdl-lock.json" with { type: "json" };

const db = await connect({ package: pkg, lock });
const result = await db.query('SELECT COUNT(*) AS n FROM "dates.calendar.day"');
console.log(await result.toArray());
```

Use `connect({ package: pkg })` to resolve the declarations at connection time, or `connect({ lock })` to open the pinned versions. With both, the SDK also checks aliases and declarations before making requests. Join dependencies using `"alias.namespace.table"` in SQL.

Declare data and vocabulary packages in the same `dependencies` map. Use `connect({ package: pkg, lock, only: ["dates"] })` to open only the inputs needed for SQL. The SDK checks all entries locally and contacts just the selected aliases. Omit `only` to open all dependencies.

Stored dependency requirements accept exact `1.2.3`, `^1.2.3`, `~1.2.3`, `*`, or comma-separated comparisons such as `>=1.0.0, <2.0.0`. Use three nonnegative safe integers without leading zeros, prerelease labels or build metadata. Use `latest` and abbreviated ranges such as `^1` only for direct connections.

Import only trusted projects. These inputs open public HTTP(S) datasets. Use `{url, version}` in every declaration and in each format 2 lock entry’s `requested` field. A registry override cannot redirect these URLs. Use package names only in direct calls or with `fdl install`. Before shipping JSON in a browser bundle, check that all of its contents, including host URLs, can be shared.

## Count rows in a public dataset

In a Node.js project, install the SDK version used in this guide.

```sh
npm install @queria-io/fdl@0.37.1
```

Save this as `count.mjs` and run `node count.mjs` with Node.js 24. The result is `[{ n: 63 }]` for Tokyo in version 1.2.0 of Japan's local government code dataset. No token is needed.

```js
import { connect } from "@queria-io/fdl";

const db = await connect("https://data.queria.io/datasets/queria/lg_code/", {
  version: "1.2.0",
});
const result = await db.query(`
  SELECT COUNT(*) AS n
  FROM "main.mart_lg_code"
  WHERE prefecture = '東京都'
`);
console.log(await result.toArray());
```

To query another public FDL v2 dataset, look up its names in the [Queria catalog](https://queria.io/en/datasets). Use the package root at `https://data.queria.io/datasets/<owner>/<dataset>/`. Omit credentials, query strings and fragments. Quote the entire identifier as `"schema.table"`. Use single quotes for string values.

In a browser, bundle the same module with a tool such as Vite and serve it over HTTPS or localhost. Cross-origin data hosts must allow the page to read the catalog and data, including byte ranges.

## Reproduce a query

Omitting `version` selects the latest available release at connection time. All tables stay on that commit until you reconnect. Record the commit ID with your results. This example resolves a version and reopens the same commit to count all 1,965 rows.

```js
import { connect, resolve } from "@queria-io/fdl";

const url = "https://data.queria.io/datasets/queria/lg_code/";
const dataset = await resolve(url, { version: "1.2.0" });
console.log(dataset.commit, dataset.catalogUrl);
const db = await connect(url, { version: dataset.commit });
const result = await db.query('SELECT COUNT(*) AS n FROM "main.mart_lg_code"');
console.log(await result.toArray());
```

- `resolve` returns metadata including the commit, version and catalog URL. It reads `datapackage.json` and, for a legacy-only index without `id`, verifies the selected manifest to obtain the ID. It does not probe the catalog.
- `version` accepts a release number, UUIDv7 commit or range. The highest available match wins. Ranges support `*`, `^`, `~`, `=` and comparisons separated by commas or spaces. An explicitly selected expired release throws `ExpiredError`. A commit must appear in the release list.
- `versions` lists releases in catalog order, including unavailable ones. `connectCatalog` opens a trusted URL ending in `/rest/<commit>` directly, bypassing release status and package hash checks.

## Join two datasets

Save this as `join.mjs`. Each alias pins its own version. The two joins match local government codes against prefectures and cities in the address register. The script prints both commit IDs and `[{ n: 1918 }]`. The count includes only matching rows.

```js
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
console.log(await result.toArray());
```

Aliases are case-sensitive. Use ASCII letters, digits and underscores, starting with a letter or underscore. After FROM or JOIN, use `"alias.schema.table"` or `"alias"."schema"."table"`. Separate components cannot contain dots. Sources open concurrently. Reusing the same source object shares its reader. SQL reads only the tables it references.

### Read a named file (development build)

```js
import { resolve } from "@queria-io/fdl";

const pkg = await resolve("https://example.org/analysis/", { version: "1.0.0" });
const yaml = await pkg.resource("population").text();
```

Use the logical name from the published manifest or the `name` column of its `fdl.resources` Iceberg table. For example, `await pkg.resource("originals/report.pdf").bytes()` reads a PDF. The SDK checks the manifest first. For indexed files it looks up the exact name in the same commit and ignores deleted rows. A package can contain just a model and pinned dependencies. No catalog request is needed for the model. Each call downloads the entire file and verifies its length and SHA-256 using Web Crypto. Choose `bytes()` for binary files, `text()` for UTF-8, or `json()` for JSON. All three accept `{ signal }`. Validate the content before using it to generate SQL.

### Use a package's direct dependencies

On a resolved dataset, `describe()` reads the pinned package description and `dependencies()` lists direct pins by local name. Both reuse successful reads. For listed releases the SDK verifies the description's SHA-256 against the trusted release entry using Web Crypto. This check covers only the fetched description. It does not verify Parquet files or recursively fetch dependencies.

For a trusted parent, a source entry may contain `from` (the resolved parent or a single-package connection) and `dependency` (its local name) in place of `url`. Only selected HTTP(S) pins are opened. The upstream release must match the recorded commit, version, declared hash and dataset ID. Local file pins cannot be opened. Parent credentials are never inherited. When passing a token or custom fetch for a dependency, set `trustedRoot` to the exact expected dataset root.

## Choose a result format

Consume each result **once**. Use `toArray()` for row objects, `toColumns()` for all columns in memory or `batches()` to process successive groups of rows. This example runs two queries on one connection. It prints the codes `010006`, `011002`, `011011` as strings, then the row count `3`.

```js
import { connect } from "@queria-io/fdl";

const db = await connect("https://data.queria.io/datasets/queria/lg_code/", {
  version: "1.2.0",
});
const sql = 'SELECT lg_code FROM "main.mart_lg_code" ORDER BY lg_code LIMIT 3';
const { columns } = await (await db.query(sql)).toColumns();
console.log(columns.lg_code.values);

let total = 0;
for await (const batch of (await db.query(sql)).batches()) {
  total += batch.rows;
}
console.log(total);
```

Each column has `values`. A zero in an optional `valid` bitmap marks a null at that index. Ordinary arrays store nulls directly. Integer results may be `bigint`. Convert them to strings before JSON serialization if necessary.

## Serve a count from Cloudflare Workers

Use this module as the Worker entry point. With compatibility date `2026-01-01`, a GET returns `[{"n":1965}]`. Keep the connection within a single request. The query signal remains active while consuming the result. A connection signal applies only to setup.

```js
import { connect } from "@queria-io/fdl";

export default {
  async fetch(request) {
    const db = await connect("https://data.queria.io/datasets/queria/lg_code/", {
      version: "1.2.0",
      signal: request.signal,
    });
    const result = await db.query('SELECT COUNT(*) AS n FROM "main.mart_lg_code"', {
      signal: request.signal,
    });
    return Response.json(await result.toArray());
  },
};
```

## Authentication and cancellation

Pass `token` and optionally `fetch` per source over HTTPS. Keep private tokens on the server. A custom fetch receives an absolute URL and request options. Preserve authorization, manual redirects, HEAD, Range and the abort signal. Cancel a superseded query with an AbortController. Synchronous decoding can continue until the next cancellation check. Reopen when permissions change and isolate caches by user.

## Performance and precision

Reuse the connection for related queries. Each pinned reader caches table metadata, Avro objects and up to 4 MiB of other byte ranges (1,024 entries). SQL runs on each call. The following options are off by default and apply per source.

| Option | When to try it | Cost |
| --- | --- | --- |
| `coalesceRanges` | Combine concurrent reads on one Parquet file handle | More bytes across gaps |
| `prefetchMetadata` | Start two speculative Avro reads with the table request | Up to two wasted requests |
| `sortCacheBytes` | Reuse sort keys and ranks between pages | Extra first-page work and memory |

The sort budget estimates retained index size, not total memory. One completed index serves both directions. Changing the table, key or filter can rebuild it. Eligible queries use a single table with known live row count, plain columns or a star, one unqualified int, long or string sort key, and a limit of 1–4,096 with optional offset. One comparison of an unqualified int, long or string column with a matching literal is allowed. Other queries and over-budget indexes use regular SQL. Missing display columns still require reads.

SQL support follows Squirreling. Exact comparisons use unscaled integers and epoch microseconds. Projected decimals are fixed-point strings and timestamps are millisecond JavaScript Dates. Except for the SUM case below, queries using decimals or comparing, grouping or ordering timestamps require a single SELECT. For joins, use explicit columns and ON, avoid duplicate column names across tables and omit USING and stars. Simply projecting a timestamp in the outer SELECT does not impose this restriction.

For a single table, `SUM(amount) AS total` returns a fixed-point string at the column's original scale. NULLs are skipped. An all-NULL group returns NULL. Empty input returns a single NULL total without grouping and no rows with grouping.

You can group by several ordinary columns (`GROUP BY company, yr`) and compute multiple aliased DECIMAL sums in the same SELECT. The reader keeps one running total per group and sum. Many distinct keys can still use substantial memory.

CTEs and FROM subqueries may rename columns across multiple steps, including a subsequent `LAG(total) OVER (ORDER BY yr)`. Only one step may aggregate. A second SUM over totals, grouping expressions, DISTINCT, FILTER on SUM, AVG, joins and arithmetic, comparisons or sorting on totals are rejected in this plan.

## Advanced access and migration

In development builds, unchanged tables can share snapshots across commits. Use the same SQL and connection options. The reader checks the pinned REST `metadata-location` and can still read the selected release after the originating release expires if the shared objects remain available. Once the connection recognizes a shared snapshot, it stops predicting commit-specific Avro paths.

- `icebergResolver` supplies an Icebird resolver for a pinned catalog. It prefetches metadata by default. Set `prefetchMetadata` to false to disable it. Other Iceberg clients need their own credentials.
- `metadataCache()` wraps stores with `id`, `text`, `size` and `range`. Use one wrapper per access policy, unique IDs per dataset and access scope, and stop ranges at EOF. Only completed table definitions and Avro reads are shared for up to 30 seconds, 16 entries and 256 KiB per entry. Stores without an ID pass through.
- Since 0.36, import SQL functions from the package root. SQL has no physical row offsets. Keep applications requiring the old file readers on exactly 0.35.0 until migrated.
- See the [reader design](design/package-reader.md), [local fixtures](test/v2/README.md) and [release workflow](.github/workflows/release.yml). Contributors run `pnpm check`, `pnpm typecheck`, `pnpm test`, `pnpm build`, `pnpm test:v2` and `bash test/pack.sh`. The optional `node test/live-performance.mjs` checks public results and network budgets after a build.

### Release staging for maintainers

On a push to main, CI checks the package and uses Conventional Commits to determine whether to create a release and stage it for approval. To stage a preview or select a specific commit, run **Stage npm release** manually from main. Enter a stable base version higher than the published stable versions. Leave the commit blank for the dispatch SHA or specify a full lowercase SHA from its history.

The default channel is `next`. For a given base the first preview ends in `-next.0`, followed by the next published sequence number. Pending approvals do not appear in the registry. Approve or discard them before staging again. Choose `latest` explicitly for a stable release. Verify the source SHA, version and channel in the run summary before approving the tested tarball on npm.
