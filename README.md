# @queria-io/fdl

Resolve an [FDL](https://github.com/queria-io/fdl) v2 package to a fixed Iceberg REST catalog over HTTP(S). The core has no runtime dependencies. The optional SQL entry point uses [Icebird](https://github.com/hyparam/icebird) and Squirreling to run read-only queries in the client.

Use DuckLake to edit tables or import CSV, JSON or Parquet directly with `fdl table add`. Use the FDL CLI to package and publish versions. The JavaScript SDK only reads them.

This branch targets `0.36.0-next.0`. The preview workflow runs manually on main and stages only `0.36.0-next.N` with npm tag `next`. The install commands below apply after preview publication.

## Resolve a version

```sh
npm install @queria-io/fdl@next
```

```ts
import { resolve } from "@queria-io/fdl";

const url = "https://data.queria.io/datasets/queria/reinfolib/";
const dataset = await resolve(url, { version: "^1.4" });
console.log(dataset.version, dataset.commit, dataset.catalogUrl);
const description = await dataset.describe();
```

Pass the dataset root. The returned catalog URL ends in `/rest/<commit>` and can be used with another Iceberg REST client. Supply that client's authentication separately. The URL contains no token.

- Omit `version` for the latest available release. An exact version such as `1.4.2` pins a release. FDL ranges such as `^1` or `^1.4` select the highest available release in the same major at or above the lower bound.
- Published versions need only the version list. Call `describe()` to fetch package information from `datapackage-<id>.json` or `commits/<id>.json`. Only a 404 triggers the alternate path. Table access never needs a package file list.
- A commit ID may also identify an unpublished commit. Resolution then reads its description to check availability and returns an undefined version.
- Explicit requests for withdrawn or expired versions throw `ExpiredError`. Reconnect to pick up a newer release.

## Query with SQL

Install the SQL peers alongside the SDK. Use Node 20+ or an ES module bundler.

```sh
npm install @queria-io/fdl@next icebird@0.10.10 squirreling@0.17.17 hyparquet@1.35.4 hyparquet-compressors@1.1.6
```

```ts
import { connect } from "@queria-io/fdl/sql";

const db = await connect("https://data.queria.io/datasets/queria/reinfolib/", {
  version: "1.4.2",
});
const result = await db.query(`
  SELECT year, SUM(current_price) AS total
  FROM "real_estate.land_prices"
  WHERE prefecture_code = '13'
  GROUP BY year
  ORDER BY year
`);
console.log(await result.toArray());
```

Quote the complete table identifier, including its namespace. Use unique output names, especially in joins. The SQL dialect is Squirreling's. Each connection pins one version and exposes the same fields as `resolve()`. It reuses catalog configuration and immutable Avro reads across queries. Release the connection to release that cache.

### Choose one output per query

```ts
const sql = 'SELECT year, current_price FROM "real_estate.land_prices" LIMIT 10000';
const { rows, columns } = await (await db.query(sql)).toColumns();
const prices = columns.current_price!;
for (let i = 0; i < rows; i++) {
  if (prices.valid?.[i] !== 0) console.log(prices.values[i]);
}

const controller = new AbortController();
const stream = await db.query(sql, { signal: controller.signal });
for await (const batch of stream.batches()) {
  console.log(batch.rows, batch.columns.year!.values);
}
```

Each result exposes its column names and can be consumed once. Run the query again for a different representation.

- `toArray()` collects row objects.
- `toColumns()` collects column vectors. Native batch plans can skip row objects. Plans that only return rows, including some aggregates, are converted from the row stream.
- `batches()` yields the same column format incrementally. Prefer it for large results. A query may still buffer intermediate data for sorting or aggregation.

Numeric columns may use typed arrays. A zero in the optional validity mask marks a null. Ordinary arrays contain nulls directly. Empty or all-null results can use ordinary arrays. Integers may be bigint. Avoid assuming a fixed vector type across batches.

### Precision

Queries that reference a top-level DECIMAL, TIMESTAMP or TIMESTAMPTZ use an integer scan of the Iceberg snapshot. Comparisons use the original SQL literals, fixed-point integers and epoch microseconds. Use plain decimals or `timestamp '1969-12-31 23:59:59.999999'`. Offsets on `timestamptz` literals are honored. The default zone is UTC.

Use one SELECT on one table. Comparisons, IN, BETWEEN, IS NULL, GROUP BY, COUNT(*) and ordering are supported. Arithmetic, SUM, AVG, other functions on those values, nested exact types and unsupported expressions throw. This path reads projected columns across files without predicate pruning. For exact aggregates, use the pinned catalog in an engine with appropriate decimal support.

All outputs return fixed-point strings for decimals. Timestamps become JavaScript Dates after evaluation, so distinct microseconds can display as the same millisecond. Use the catalog directly if you need microseconds in the output.

### Authentication

Pass `{ version, token }` to either entry point with a bearer token for the dataset. Use HTTPS for credentials. The client rejects redirects and requires the static catalog and all referenced files to be under the dataset root. Cross-origin storage, signed object URLs and credential vending are outside this transport. Browser deployments need CORS for the relevant GET, HEAD, Range and Authorization requests. Keep long-lived credentials out of browser bundles.

Both entry points accept a fetch function for service bindings, local mirrors or R2 adapters. It receives absolute dataset URLs and RequestInit for JSON, HEAD and byte-range GET requests. Preserve the headers and reject redirects. Return 404 for missing objects.

```ts
const db = await connect(url, {
  fetch: (url, init) => env.DATA.fetch(url, init),
});
```

## Migration

This is a breaking redesign. Replace `open()` with `resolve()` for package metadata or `connect()` for queries. Replace table and Parquet readers, filters and row counts with SQL. The old store, Node, DuckDB, follow and precision helper APIs are removed. To poll for updates, resolve the same version range again and compare commits. For a separate SQL engine, use `catalogUrl` directly. Keep existing consumers on 0.35.0 until migrated.

For indexed lookups, store stable keys and query them with IN or ranges. SQL OFFSET does not identify a physical row after deletes or file rewrites. Where an index must address physical positions, keep that code in the index reader. Pin the commit and file path, resolve the snapshot through Iceberg, and use Hyparquet rowStart/rowEnd with field IDs and position deletes applied. Rebuild the index when its snapshot changes.

## Development

Run `pnpm install --frozen-lockfile`, `pnpm check`, `pnpm typecheck`, `pnpm test` and `pnpm build`. Tests serve three local FDL releases through a mocked fetch transport. See `test/make-fixture.sh` to regenerate the data. `test/make-precise-fixture.sh` also builds a local Iceberg snapshot and 53 DuckDB reference sets for precision tests.
