# @queria-io/fdl

Read datasets published with [FDL](https://github.com/queria-io/fdl) v2 from JavaScript, without a query engine: find a version, load its static Iceberg REST catalog, resolve the current schema, manifests and position deletes with [Icebird](https://github.com/hyparam/icebird), and read the Parquet files by range with [hyparquet](https://github.com/hyparam/hyparquet). It runs in Cloudflare Workers, browsers and Node.

Use DuckLake to create and update data. The FDL CLI packages tables and descriptions, freezes their contents with `fdl commit`, uploads them with `fdl push`, and publishes a version with `fdl publish`. FDL JS is read-only. It cannot insert, update or delete rows, change schemas, create commits or publish versions. Local footer caches do not modify the dataset.

The version of this package to install depends on the FDL that published the dataset. Look at the file at the dataset's root:

| Dataset | File at the root | Install |
| --- | --- | --- |
| FDL v2 with a static Iceberg REST catalog | `datapackage.json` | `@queria-io/fdl` |
| FDL v1 (`fdl-cli` 0.x) | `fdl.json` | `@queria-io/fdl@0.32` |

With a dataset of FDL v1, this version throws an `FdlError` that says so.

## Install

```bash
npm install @queria-io/fdl
```

It is an ES module with type definitions, for Node 20 or later and any bundler.

## Use

```ts
import { httpStore, open, readTable } from "@queria-io/fdl";

const store = httpStore("https://data.example.org/towns/");
const version = await open(store);
const rows = await readTable(store, version, "main.town", {
  where: ["local_government_code", "131016"],
  columns: ["name"],
});
```

`readTable` reads a table across all its data files. Without `where` it reads every row, and without `columns` every column. A column that the table lacks is left out, so a program can ask for one that a later version adds, but `readTable` throws when the table has none of the columns. The column in `where` is always returned. Use `await tableNames(version)` for the catalog listings and `await rowCount(version, "main.town")` to count live rows using the Iceberg manifests and position deletes.

### Pin a REST endpoint

```ts
import { openCatalog, readTable } from "@queria-io/fdl";

const pinned = openCatalog("https://data.example.org/towns/rest/01a2c94b-7726-76f8-8920-da05260c7464");
const rows = await readTable(pinned.store, pinned, "main.town");
```

This starts at the fixed FDL catalog and skips package discovery, including version status checks. Access control must be enforced by the host. The endpoint must serve FDL's single-level, unpaginated static layout. Only Parquet data with position deletes (including v3 deletion vectors) is supported. Missing catalog metadata and unsupported delete types cause errors. There is no fallback to files listed in the package description.

### Migrating from 0.35

Await `tableNames`, `tableFiles` and `rowCount`. Data files now carry `deleted`, a set of physical row positions, instead of a delete file path. Use `await version.describe()` where you need the former `version.manifest`. Use the same store for version resolution and reading. Hosts with only package descriptions must publish the static catalog before upgrading.

## Versions

`open` and `follow` take the version to read:

| Version | Reads |
| --- | --- |
| `"latest"` (default) | The highest version number |
| `"^2"`, `"^2.1"` | The highest version compatible with it: the same major number, and not lower |
| `"2.1.0"` | That version |
| A commit ID | That commit, which may be pushed and not published |

FDL raises the major number when a table or column is removed or a type changes, so a program that follows `"^2"` does not break when 3.0.0 is published.

Published versions carry a commit, version number and creation time from the version list. Call `await version.describe()` to fetch descriptions, licenses and sources. For unlisted commits, `open` still checks the package document for withdrawal. The manifests of FDL 2.0 (`datapackage-<ID>.json`) and of the previews before it (`commits/<ID>.json`) are both read, also side by side in one dataset. The functions here take either, but the names of some properties differ between the two. When the data of a version was deleted (the version list marks it expired or withdrawn), `open` throws `ExpiredError`. A range leaves such versions out while another one matches.

## Following a version

`follow(store, load, version)` is for a long-running reader. It keeps what `load` makes from a version, such as open files or loaded rows, and answers every call at once with what it holds:

```ts
const towns = follow(store, (version) => readTable(store, version, "main.town"), "^2");

// in fetch
const { version, value } = await towns((p) => ctx.waitUntil(p.catch(console.error)));
```

At most once a minute, a call also reads the version list again and passes that work to `waitUntil`. A new version is loaded there, and replaces the held one only when `load` has finished. When the read or `load` fails, the held version stays and the promise rejects. Without `waitUntil`, the first version is kept. A version number or a commit ID is loaded only once.

When that read finds that the held version was withdrawn or expired and no other takes its place, the next call throws `ExpiredError` with the reason.

## Read vectors and keep exact values

```ts
import { readTableColumns } from "@queria-io/fdl";

const { rows, columns } = await readTableColumns(store, version, "main.town", {
  columns: ["name", "population"],
  rowStart: 0,
  rowEnd: 10000,
});
const population = columns.population!;
for (let i = 0; i < rows; i++) {
  if (population.valid?.[i] !== 0) console.log(population.values[i]);
}
```

Both table readers take a half-open range of live rows in manifest order, after position deletes and before `where`. For a single opened file, `readColumns(parquet, options)` uses physical offsets like `readRows`. Numeric vectors use typed arrays. A zero in the optional validity mask marks a null. Other arrays contain nulls directly. Longs use BigInt64Array unless `longAsNumber: true` requests Float64Array, which rejects unsafe integers.

Icebird's `prepareScan()` handles projection, manifests, deletes and compatible predicate pruning. FDL JS checks the remaining conditions and collects batches in order. An explicit row range disables predicate pruning to preserve offsets. Prefixes and string ranges are checked after reading. Set `maxGapBytes: 131072` to join nearby concurrent Parquet reads within a file. This can save requests at the cost of additional bytes. It is off by default.

By default decimals are numbers and timestamps are Dates. Both conversions can lose precision. For exact values use `decimalAsString: true` and `timestampAsMicros: true` on either table reader. Use decimal strings and bigint epoch microseconds respectively in `where`. Decimal comparisons are numeric. Timestamps with sub-microsecond fractions are rejected. For example:

```ts
const payments = await readTableColumns(store, version, "main.payments", {
  columns: ["amount", "paid_at"],
  decimalAsString: true,
  timestampAsMicros: true,
  where: ["amount", { gt: "9.99" }],
});
```

When the projection needs exact conversion or the caller supplies a footer cache, the reader uses Icebird manifests and reads Parquet directly with hyparquet. This path skips range joining and avoids relying on rounded statistics for exact filters. It may materialize rows before building vectors. Both paths use the same static REST catalog and require no package file list.

## Reading files

`readTable` opens the files each time. To keep them open, list them with `tableFiles` and open them with `openParquet`:

```ts
import { openParquet, readRows, readWhere, tableFiles } from "@queria-io/fdl";

const [file] = (await tableFiles(version, "main.town")) ?? [];
if (!file) throw new Error("No data file");
const parquet = await openParquet(store, file);
await readRows(parquet, { rowStart: 0, rowEnd: 100, columns: ["name"] });
await readWhere(parquet, "local_government_code", "131016", ["name"]);
```

`readWhere` reads only the row groups whose min/max can hold the value, so it reads little from files sorted by that column. Besides a value, it takes a condition, as `where` of `readTable` does:

```ts
await readWhere(parquet, "local_government_code", { in: ["131016", "131024"] });
await readWhere(parquet, "population", { gte: 1000, lt: 5000 }); // >=, >, <=, < and BETWEEN
await readWhere(parquet, "address", { prefix: "東京都千代田区" }); // LIKE '東京都千代田区%'
```

Strings compare in code point order, as Parquet's statistics do, and null matches nothing. For a value or `in`, when min/max leaves more than one row group, `readWhere` also reads the columns' bloom filters and leaves out the row groups whose filter holds none of the values. `rowRangesFor(parquet.metadata, column, condition)` gives the row ranges that min/max leaves.

Rows are read as Iceberg readers return them. Deleted rows are left out. Columns are found by their Iceberg field ID, which is the Parquet `field_id`, so a renamed column is read under its new name, a dropped one is left out, and one added after a file was written is null in that file's rows. Fields inside a `struct`, `list` or `map` are found the same way. Values are typed as hyparquet returns them, except that a `long` column is always a `bigint`.

For exact decimals, pass `decimalAsString: true` to `readRows`. It returns each Parquet DECIMAL as a string with the scale stored in the file, including decimals inside structs, lists and maps. For example, `90071992547409.93` stays `"90071992547409.93"` without passing through a JavaScript number. Nulls stay null. Other reads of the same file keep the default types.

```ts
await readRows(parquet, { columns: ["amount"], decimalAsString: true });
```

## Stores

A store is where the dataset's root is. Keys are paths under it (`datapackage.json`, `datapackage-<ID>.json`, `tables/...`).

| Store | Reads from |
| --- | --- |
| `httpStore(root, { fetch, headers })` | A URL, with `Range` requests |
| `r2Store(bucket, prefix)` | An R2 binding in Workers |
| `fileStore(dir)` from `@queria-io/fdl/node` | A local folder |

Each retries a failed request once. A store is three functions (`text`, `size`, `range`), so another one is a few lines. `isImmutable(key)` tells a caching store which objects it can keep for good: all but the version list and what describes one version (`datapackage-<ID>.json`, `commits/`, `catalog/`, `rest/`). Those may be replaced or deleted along with the data of a version, so keep them for a minute at most, or readers get a 404 for the deleted data instead of `ExpiredError`.

## Caching footers

Data files never change, so their footers can be kept forever: pass `{ cache: cacheApiFooterCache(caches.default) }` (Workers) or `memoryFooterCache()` to `openParquet` or `readTable`. Entries are filed under the store's `id` (`httpStore`, `r2Store` and `fileStore` set one), so one cache can serve several datasets. Give a store of your own an `id` before it shares a cache.

## Attaching in DuckDB

`attachSql` from `@queria-io/fdl/duckdb` gives the statement that reads one version in DuckDB 2 or later, through the static Iceberg REST catalog that FDL writes on object storage. It does not run DuckDB: run the statement wherever yours is (WASM, Node, a server).

```ts
import { attachSql } from "@queria-io/fdl/duckdb";

const url = "https://data.example.org/towns/";
await conn.query("INSTALL iceberg; LOAD iceberg");
await conn.query(attachSql("towns", url, await open(httpStore(url), "^2")));
await conn.query("SELECT * FROM towns.main.town");
```

## Develop

```bash
pnpm install
pnpm test
pnpm typecheck
pnpm check
pnpm build       # dist/
```

Releases are made from the commit messages ([Conventional Commits](https://www.conventionalcommits.org/)). Each push to `main` runs the Release workflow: when the commits since the last tag include a `fix:` it publishes a patch version, a `feat:` a minor one, and a breaking change (`!` after the type, or a `BREAKING CHANGE:` footer) a minor one. It publishes to npm, tags the commit `v<version>` and makes a GitHub release. `docs:`, `chore:`, `test:` and the like release nothing.

`test/fixture/repo` is a small dataset made by the `fdl` command (v2) and DuckDB: `FDL=fdl PYTHON=python test/make-fixture.sh` remakes it.
