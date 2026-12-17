# @queria-io/fdl

Read DuckLake tables published as [FDL](https://fdl.queria.io) datasets from JavaScript, without DuckDB: resolve a ref to a version, list the data files of its tables from `tables.json`, and read the Parquet files by range with [hyparquet](https://github.com/hyparam/hyparquet). It runs in Cloudflare Workers, browsers and Node.

Reading never writes to the store; only the [retention](#retention) functions for a dataset's host do. Rows are read as DuckLake returns them: `openParquet` reads a data file's delete file, and `readRows` and `readWhere` leave out the deleted rows. Columns are found by the `id` that `tables.json` lists for each column, which DuckLake writes as the Parquet `field_id`, so a renamed column is read under its new name, a dropped column is left out, and a column or `struct` field added after a file was written holds its default (or null) in that file's rows. Fields inside a `struct`, a `list` or a `map` are found the same way. Defaults of every type DuckLake takes a default for are typed as hyparquet returns the column: a `Date` for dates and timestamps, microseconds (nanoseconds for `time_ns`) as a `bigint` for times, with a `timetz` moved to UTC.

## Install

```bash
npm install @queria-io/fdl
```

It is an ES module with type definitions, for Node 20 or later and any bundler.

## Use

```ts
import { httpStore, open, openParquet, readWhere, tableFiles } from "@queria-io/fdl";

const store = httpStore("https://data.example.org/towns/");
const version = await open(store); // HEAD, or open(store, "2025-final"), or a version ID
const [file] = tableFiles(version, "main.town") ?? [];
const parquet = await openParquet(store, file);
const rows = await readWhere(parquet, "lg_code", "131016", ["name"]);
```

`readWhere` reads only the row groups whose min/max can hold the value, so it reads little from files sorted by that column. Besides a value, it takes a condition:

```ts
await readWhere(parquet, "lg_code", { in: ["131016", "131024"] });
await readWhere(parquet, "population", { gte: 1000, lt: 5000 }); // >=, >, <=, < and BETWEEN
await readWhere(parquet, "address", { prefix: "東京都千代田区" }); // LIKE '東京都千代田区%'
```

Strings compare in code point order, as Parquet's statistics do, and null matches nothing. For a value or `in`, when min/max leaves more than one row group, `readWhere` also reads the columns' bloom filters (in one request when they are next to each other, as DuckDB writes them) and leaves out the row groups whose filter holds none of the values. DuckDB writes bloom filters only for dictionary-encoded columns, so they help on columns with repeated values that sit in a few row groups, and on values a file does not hold at all.

## Opening a single-table FDL Package 0.1

Use `openPackage` for an HTTPS descriptor or `openLocalPackage` for a local file in Node. The storage reader `open` never discovers packages automatically.

```ts
import { openPackage, readRows } from "@queria-io/fdl";
import { openLocalPackage } from "@queria-io/fdl/node";

const source = { publisher: "example.org/post", alias: "zipcode" };
// Only trust the first descriptor if you already trust its source.
const local = await openLocalPackage("./zipcode/datapackage.json", {
  ...source,
  trustInitial: true,
});
console.log(local.relation); // zipcode.addresses.postal_codes
console.log(await readRows(local.parquet, { rowEnd: 10 }));

// Check an identical copy of that release against the known descriptor hash.
const remote = await openPackage("https://example.org/zipcode/1.0.0/datapackage.json", {
  ...source,
  descriptorHash: local.descriptorHash,
});
console.log(remote.name, remote.version, remote.resourceHash);
```

Supply the publisher identity yourself. Pass either a trusted `descriptorHash` (`sha256:` and 64 lowercase hex digits) or explicit first-use trust. The reader hashes the original descriptor bytes and returns the parsed `descriptor` with its metadata. It reads the entire Parquet file into memory, checks its required SHA-256 hash and optional byte count before parsing, and serves subsequent reads from those bytes. Use this for files that fit in memory. Web Crypto is required.

The descriptor needs a name, a version (optional only for local authoring with `trustInitial: true`) and exactly one resource with `type: "table"`, `format: "parquet"` and a name like `addresses.postal_codes`. Use a relative resource path with ASCII letters, digits, dots, underscores and hyphens in each directory or file name. Redirects, URL credentials, query strings, fragments and paths outside the package are refused. Keep the local directory stable during reads.

An embedded Table Schema must list all top-level Parquet columns in `fields` by exact name and order. Omit `fieldsMatch` or set it to `"exact"`. A name, order, count or type mismatch raises `invalid`. Nested columns, other match modes and other field types raise `unsupported`.

| Field type | Parquet type |
| --- | --- |
| `string` | UTF-8 string |
| `integer` | Integer, preserving its width |
| `number` | Floating point or decimal |
| `boolean` | Boolean |
| `date` | DATE |
| `datetime` | TIMESTAMP |
| `any` (default when omitted) | Any flat column |

The reader preserves `constraints`, `title` and `description` in `descriptor` without validating them. Parquet determines nulls. The reader ignores `missingValues`, so empty strings stay empty.

This subset rejects dependencies, views, indexes and extra resources. It returns a qualified relation name for the caller and does not register SQL tables or manage lock files.

## Reading a whole table

`readTable` reads a table across all its data files, in the order `tables.json` lists them, without deleted rows, as `readRows` reads each file:

```ts
import { readTable, rowCount } from "@queria-io/fdl";

rowCount(version, "main.town"); // from tables.json, nothing read
const page = await readTable(store, version, "main.town", {
  columns: ["lg_code", "name"],
  offset: 100,
  limit: 50,
});
```

`offset` and `limit` count rows as the table holds them, after deleted rows are left out. The files wholly before `offset` are skipped by the row counts in `tables.json`, so they are never opened, and within a file only the row groups the range reaches are read. It takes `cache` and `onRead` as `openParquet` does.

## Conditions on several columns

`readFilter` takes conditions on several columns in [hyparquet's filter shape](https://github.com/hyparam/hyparquet#filtering):

```ts
import { readFilter } from "@queria-io/fdl";

await readFilter(parquet, { prefecture: "茨城県", population: { $gte: 10000 } }); // AND
await readFilter(parquet, { $or: [{ lg_code: { $in: ["082201", "082031"] } }, { name: { $prefix: "つくば" } }] });
await readFilter(parquet, { note: null }, ["lg_code"]); // IS NULL, returning lg_code only
```

A column's condition is a value, or operators that must all hold: `$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`, `$in`, `$nin`, `$not` and `$prefix` (`LIKE 'xxx%'`, which hyparquet does not have). Filters combine with `$and`, `$or` and `$nor`. Null matches an equality with null alone (`{ c: null }`, `$in` with null); every other comparison with null is false, as in SQL, so `{ c: { $ne: "x" } }` leaves out the rows where `c` is null. A `Date` compares with dates and timestamps, and `5` matches an `int64` 5n.

Only the row groups whose min/max can match are read, and for the equalities at the top level (alone or under `$and`), the row groups whose bloom filter holds none of the values are left out too. Columns are found by `field_id` as `readRows` finds them, so a renamed column is filtered under its new name and a column added later by its default. The filter's columns are read to test each row, but only the columns you give are returned.

`readTable` takes the same filter, and then counts `offset` and `limit` in matching rows. With a limit, it reads the files one after another and stops once it has enough:

```ts
await readTable(store, version, "main.town", { filter: { prefecture: "茨城県" }, limit: 20 });
```

## History

`log` lists the versions of a branch by first parent, newest first, as `fdl log` does. Expired versions are listed too, since their `version.json` stays, and marked `expired`:

```ts
import { isAncestor, log, mergeBases, readRecord } from "@queria-io/fdl";

const page = await log(store, "main", { limit: 50 });
for (const { record, expired } of page) console.log(record.seq, record.id, record.created_at, expired);
const after = page.at(-1)?.record.parents[0]; // undefined once the first version is listed
if (after) await log(store, after, { limit: 50 }); // the page after

await readRecord(store, id); // one version's record, expired or not, without tables.json
await isAncestor(store, id, "main"); // through every parent
await isAncestor(store, id, "main", { firstParent: true }); // on the branch's own line
await mergeBases(store, "main", "feature"); // the version IDs where they parted
```

A parent that is not a version ID is refused with `FdlError`, since the ID becomes part of a path.

## Refs

`listRefs` lists every branch and tag from `refs.json`, for readers that cannot list the store:

```ts
import { listRefs } from "@queria-io/fdl";

const { head, refs, complete } = await listRefs(store);
// head: "refs/heads/main", refs: { "refs/heads/main": "019a…", "refs/tags/2025-final": "019a…" }
```

`refs.json` may lag behind the refs, so resolve a ref itself (`resolve`, `openRef`) for its current version. Entries whose name or version ID is not in the spec's form are left out. A dataset without `refs.json` lists only its default branch, with `complete` false.

## What changed between versions

`readDiff` gives what changed, as `fdl diff` shows it: tables added and dropped, row counts, column changes, tables whose data files changed, and the tables, views and dependencies whose declarations changed.

```ts
import { diffVersions, readDiff, recordedDiff } from "@queria-io/fdl";

await readDiff(store); // HEAD against its first parent
await readDiff(store, "main", "refs/tags/2025-final"); // against any version
await readDiff(store, "main", null); // against nothing: every table is added
```

Against the first parent, the version's own `diff` in `version.json` is the answer (`recordedDiff` reads it from a record), so a history can show it for each version without reading more, even past retention. It knows renames. Against any other version, the two versions' `tables.json` are compared (`diffVersions`, which takes two `FileList`s). That comparison finds columns by name, so a rename shows as a drop and an add, and a type change is breaking unless every value of the old type fits the new one (`int32` to `int64`, `float32` to `float64`). Comparing with an expired version throws `ExpiredError`, since it has no `tables.json`.

## Profiles

A version may hold a profile of each table and view: its row count, what each column holds (null and distinct counts, the most common values, min, max and quartiles), its first rows and, for a table with a geometry column, the extent and a sample of its shapes. `readProfile` reads one, from a single small file, without the metadata or the data:

```ts
import { readProfile } from "@queria-io/fdl";

const profile = await readProfile(store, "main", "main.town"); // null when it has none
profile?.columns?.map((c) => [c.name, c.distinct_count]);
```

Profiles are optional, so a reader must work without one. A version past retention has lost its profiles and throws `ExpiredError`. The name is split into schema and table at the first `.`, and a name a path cannot hold (an empty, `.` or `..` part, or one with `/`) has no profile.

## Views and declarations

`viewNames(version)` lists the views in `tables.json`, and `viewOf(version, "main.town_count")` gives a view's `sql` and the `columns` its query returns, with DuckDB's type names.

`version.files` is the version's `tables.json`. Each table there declares its `primary_key`, its asset columns (`assets`) and `profile: false` when the writer makes no profile for it, and a view may declare `profile: false` too. `dependencies` gives each other dataset the views read, keyed by the name their SQL reads it under: its `url` and, when pinned, the `version` to read. Descriptions of the dataset live in its own tables, which read like any other table.

## Attaching in DuckDB

`@queria-io/fdl/duckdb` gives the statements to read datasets in DuckDB, as [Reading](https://fdl.queria.io/spec/reading) describes. It does not run DuckDB: run the statements wherever yours is (WASM, Node, a server).

```ts
import { httpStore } from "@queria-io/fdl";
import { attachSql, planAttach } from "@queria-io/fdl/duckdb";

const plan = await planAttach((url) => httpStore(url), {
  towns: { url: "https://data.example.org/towns/" },
  census: { url: "https://data.example.org/census/", version: "2025-final" },
});
for (const a of plan) await conn.query(attachSql(a)); // INSTALL ducklake and LOAD ducklake first
```

`planAttach` takes the datasets keyed by the name SQL reads them under, in the shape of `dependencies` in `tables.json`. Each entry reads the version `version` names (a version ID, a tag or a branch), or the one its default branch holds (the branch `HEAD` names). When a version that a dataset's `tables.json` records is past retention or withdrawn, the one `HEAD` names is attached instead; a version you name yourself is never swapped, and reading it throws `ExpiredError`, which names the dataset. An entry attached in place of a recorded version has that version in `recorded`, so you can tell the views read other data than they were committed with. The datasets the views of each version read come first in the plan, followed to the end. Each entry has the version ID it resolved to, the URL of that version's metadata, its `sha256` from `version.json` to check the metadata against, and the data path. One name at two versions is refused, since SQL could not tell them apart, and so is a name that `dependencies` would not allow (`[a-z_][a-z0-9_]*`, not `memory`, `system` or `temp`). The function you pass opens each dataset's root, so credentials stay with you. It is also called with the URLs that the datasets' `tables.json` name, so send a token only to the hosts it is meant for.

## Stores

A store is where the dataset's root is. Keys are the layout's paths (`fdl.json`, `refs/heads/main`, `versions/<ID>/tables.json`, `tables/...`).

| Store | Reads from |
| --- | --- |
| `httpStore(root, { fetch, headers })` | A URL, with `Range` requests |
| `r2Store(bucket, prefix)` | An R2 binding in Workers |
| `fileStore(dir)` from `@queria-io/fdl/node` | A local folder |

Each retries a failed request once. A store is three functions (`text`, `size`, `range`), so another one is a few lines.

## Caching

- Refs move. `openRef(store, "refs/heads/main")` opens a ref for a long-running reader, as an Iceberg table is opened: `current()` gives the version it holds, and `refresh()` reads the ref again and, only when it moved, the version it names. When a refresh fails, `current()` keeps the last version. The reader decides when to refresh; in Workers, answer with `current()` and pass `refresh()` to `ctx.waitUntil`, so each request checks the ref without waiting for it:

  ```ts
  const main = openRef(store, "refs/heads/main");
  // in fetch
  const version = await main.current();
  ctx.waitUntil(main.refresh().catch(console.error));
  ```

- Data files never change, so their footers can be kept forever: pass `{ cache: cacheApiFooterCache(caches.default) }` (Workers) or `memoryFooterCache()` to `openParquet`. With `footer_bytes` in `tables.json`, an uncached footer is one read. Entries are filed under the store's `id` (`httpStore`, `r2Store` and `fileStore` set one), so one cache can serve several datasets; give a store of your own an `id` before it shares a cache

## Retention

For the host of a dataset: `expire(store, { keep, graceMs })` takes versions out of retention as `fdl expire` does, keeping the newest `keep` on each branch, the versions refs point at, their merge bases with the default branch (the branch `HEAD` names), and those made within the grace period, and `collect(store, { graceMs })` deletes the data files and assets no live version reaches once past the grace period, as `fdl gc` does. Both read `tables.json` and never open the metadata. The assets a version reaches are read from the asset columns its `tables.json` declares, in its data files; pass `assetValues` to read them another way. While a live version's assets cannot be read, no asset is deleted.

```ts
const store = r2MaintainedStore(env.BUCKET, "towns/");
await expire(store, { keep: 7, graceMs: 86_400_000 });
await collect(store, { graceMs: 86_400_000 });
```

`expire` and `collect` take `{ dryRun: true }` to list the versions or keys without changing anything. Any store with `list` (keys and when they were written), `put` and `delete` works. `expire` also takes `by` (a person, or a process such as a scheduled job) and `message` (why, in free text), which it records in each `expired.json`.

## What it follows

[Reading](https://fdl.queria.io/spec/reading) in the specification: `HEAD` and refs are followed, `version.json` must name its own ID and a known `fdl` major version, a version with `expired.json` is refused when its tables are read (its `version.json` stays, so `readRecord`, `log` and a recorded `diff` still read it), and file paths from `tables.json` are read under `tables/`. A version without `tables.json` cannot be read with this library.

## Develop

```bash
pnpm install
pnpm test
pnpm typecheck
pnpm check
pnpm build       # dist/
```

Releases are made from the commit messages ([Conventional Commits](https://www.conventionalcommits.org/)). Each push to `main` runs the Release workflow: when the commits since the last tag include a `fix:` it publishes a patch version, a `feat:` a minor one, and a breaking change (`!` after the type, or a `BREAKING CHANGE:` footer) a minor one. It publishes to npm, tags the commit `v<version>` and makes a GitHub release. `docs:`, `chore:`, `test:` and the like release nothing.

`test/fixture/repo` is a small dataset made by the `fdl` command: `FDL=fdl test/make-fixture.sh` remakes it.
