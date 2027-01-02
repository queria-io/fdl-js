# FDL JS package reader

[日本語](package-reader.ja.md) · [Usage](../README.md)

## Decision

An application can open several tables at the same dataset version, even if the publisher releases a new version between reads. FDL JS resolves the package once and gives the application a pinned Iceberg REST catalog URL. A caller who already has that URL can use an Iceberg client directly.

The [FDL CLI](https://github.com/queria-io/fdl) creates commits, locks inputs, publishes releases and manages retention. FDL JS provides a read-only package resolver (`resolve()`) and adds SQL to the same resolved package with `connect()`.

## Package names

Use the same URL rules for registry roots and explicit URLs. Reject user information, queries, fragments, whitespace, backslashes, dot segments, encoded separators and port zero. Send bearer tokens only over HTTPS or local HTTP (localhost, 127.0.0.1, [::1]). Within a lock or a published dependency list, aliases of the same dataset ID and version must agree on commit and hash. Check the entire lock before applying `only`. For packages without tables, omit the candidate `catalogUrl` from the result of `connect()`.

`resolve` and `connect` expand `owner/dataset` under `https://data.queria.io/datasets/` by default. Use a suffix such as `@1.2.1` or the version option, never both. `versions` takes the unversioned name. Each name segment starts with an ASCII letter, digit or underscore and also permits dots and hyphens after the first character.

An explicit URL wins over registry settings. For names, choose the source registry, then the connection registry, then Queria. Contact only the selected host. Each source can be a string or an object with a name or URL in `url`. Dependency pins and trusted roots still require URLs.

## What a reader can rely on

1. Resolve a dataset root and a release selector once. Exclude unavailable releases. An explicit unavailable version must fail. Return the selected version, commit and `<root>/rest/<commit>`. A dataset commit groups tables that can each have their own snapshot ID. Resolve again to follow updates.
2. An Iceberg client uses that same catalog for every table. It gets field IDs, physical types, files, statistics and deletes from Iceberg. If the catalog is missing or inconsistent, report the failure. Reading raw Parquet paths could expose deleted rows. A missing table must remain distinguishable from an empty table.
3. Load the pinned description on demand for documentation, constraints, provenance and dependencies. FDL reuses useful Data Package properties without claiming full Data Package 2.0 compliance. Table descriptions omit both `path` and `fdl:files`. Document paths still identify document content. Keep the catalog URL on the resolved dataset. Repeating it in each table would give readers several places to look for the same endpoint.
4. Read direct dependencies at the commits recorded by the publisher. Keep their identities, versions, URLs and declared hashes available. Listing the pins neither contacts upstream hosts nor proves integrity. Following a dependency requires a separate trust decision and credentials for its root. Never embed tokens in catalog URLs or forward package credentials to another root.

## Named files

`resource(name)` resolves a single file lazily within the pinned manifest. Read only `assets/<sha256>` under the same package root, using its request settings. Reject tables, ambiguous names, invalid paths and incomplete responses. Verify size and digest before decoding. A direct entry takes precedence. On a miss, if the manifest declares the Iceberg table `fdl.resources`, use the same pinned catalog as SQL. Push the exact name as a literal into the Icebird scan and check up to two matching live rows for ambiguity. The index supplies `path`, `bytes` and `hash`. Its integrity depends on the catalog and data host, while a direct entry is covered by the manifest digest. Reuse catalog metadata and bounded ranges. Download and verify the target on every read. Applications choose how to interpret the file and which dependencies to open.

## Project inputs

Stored dependency requirements accept exact `1.2.3`, `^1.2.3`, `~1.2.3`, `*`, or comma-separated comparisons such as `>=1.0.0, <2.0.0`. Use three nonnegative safe integers without leading zeros, prerelease labels or build metadata. Use `latest` and abbreviated ranges such as `^1` only for direct connections. Apply the same rules to declarations and lockfile requested values. Comparisons allow `=`, `>`, `>=`, `<` and `<=`. Keep [release candidates and expected matches](../test/dependency-versions.json) identical to the CLI fixture.

Source `dependencies` maps aliases to `{url, version}`. Format 2 lock entries store the same object in `requested`. Reject stored shorthand names before any request, even for unselected aliases. Registry settings apply only when resolving a name supplied directly by the caller. Project files cannot supply tokens or request options. Published manifest dependencies use a separate format.

`connect({ lock })` opens the `dependencies` of a version 2 lockfile. Each entry has six fields: `requested`, `url`, `id`, `version`, `commit`, and `hash`. With `connect({ package: pkg, lock })` the SDK also compares aliases and declarations. It validates declarations, URLs and version constraints before network access. It checks the pinned release status, commit, hash and ID and verifies the description bytes before opening each catalog.

Format 1 locks store a requirement string in `requested` and can accompany source `fdl:dependencies`. Preserve the input and check the pinned ID, version, commit, hash and manifest path. If present, `catalog` must match the pinned REST URL. Stop on missing, withdrawn, expired or mismatched pins. Format 1 stores only the normalized URL, so compare dataset roots even when the declaration omits the trailing slash. Format 2 preserves the original URL and requires an exact match.

Declare vocabulary packages like any other dependency. Reject other retired dependency or definition sections in project files before network access. Published commits use an array of named pins in `dependencies`.

`only` selects aliases to connect. After validating all local declarations and lock entries, check release status and descriptions and open catalogs only for selected aliases. Other hosts receive no requests, and their aliases are unavailable in SQL. Omitting `only` opens all dependencies.

## SQL execution

Classify each row by the presence of `fdl:version`. A legacy row’s optional `name` must agree. Accept `commits/<commit>.json` or `datapackage-<commit>.json` and manifest IDs in `fdl:id` or `id` for these rows. Mixed indexes keep legacy rows first. The first new release starts at the next major above all prior majors with minor and patch zero. New rows use increasing versions in `name` and `datapackage-<commit>.json`. Reject duplicate versions or commits and require SHA-256 for active releases. Floating selectors skip withdrawn legacy rows and expired releases. All formats use `rest/<commit>`.

`resolve()` reads the index once and defers loading the description unless a legacy-only index lacks the package ID. `connect()` verifies the pinned description's digest, package ID, name and commit before opening the catalog. The candidate `catalogUrl` is used only for packages with tables. A package with no tables can expose files and dependencies without REST. References to its tables fail locally. A trusted pinned URL supplied directly to `connectCatalog()` bypasses the index and description checks.

Squirreling parses SQL and identifies tables. The SDK loads their REST metadata concurrently, checks the pinned catalog location and shares an Avro cache per connection. Icebird supplies the table sources to Squirreling. For exact decimal and timestamp comparisons the SDK uses Iceberg manifests and deletion information with Hyparquet to preserve integer values before conversion. This path skips a file by the bounds in its manifest entry and a row group by its Parquet statistics, for conditions joined by AND that compare a column with a literal. It compares strings for equality only, and decimals only against manifest bounds, since Parquet statistics arrive rounded. It reads footers ahead, eight files at a time, and keeps the order of the files. Except for the decimal sum plan below, it takes a single SELECT, and a join only ON a condition with named columns, where each exact column name belongs to one of the joined tables. A timestamp that the outermost SELECT only lists stays on the Icebird path, since both paths return the same Date. Unsupported arithmetic and aggregates on exact columns fail. Timestamp projection into Date loses sub-millisecond precision.

After tokenization, fold three-part FROM and JOIN table names into one identifier before normal alias validation. Track DECIMAL scale through aliases in a single-table pipeline of CTEs and FROM subqueries. Split the syntax tree at the one SELECT containing aliased DECIMAL sums. Squirreling streams projected inputs after filtering. The reader adds unscaled bigint values to a nullable accumulator for each group and sum, then exposes the groups to the remaining query for ordering, limits and LAG.

Composite keys use type tags and length-prefixed strings to distinguish NULL, text and numeric values. Group by plain string, number, bigint, boolean or date columns. Reject expressions, binary values, DECIMAL and TIMESTAMP keys. The accumulator count grows with distinct groups times sums. Keys, sorting and result materialization also use memory. Reject a second aggregation stage and arithmetic, comparisons or ordering on totals.

[Runtime checks](../test/v2/README.md) cover two releases, a join, deletes and an empty schema-bearing table.

## Cross-package SQL

`connect({ alias: source })` fixes a commit for every source at connection time. The connection exposes those handles in `datasets`. These snapshots are independent. To reproduce a coordinated release, select the direct pins of one trusted parent using `{ from: parent, dependency: name }`. Match the upstream release by commit, version, declared hash and ID. No recursive traversal or fallback to latest occurs.

The router validates aliases before table reads. Each table uses its own catalog, authentication, dataset boundary and Avro cache. Reusing one source object shares a reader. A dependency requires a matching `trustedRoot` before receiving a custom fetch or token. SQL runs locally in a single Squirreling plan with the same exact comparison checks as single-package queries.

## Repeated reads

Each pinned catalog keeps validated table metadata and completed Avro objects. One GET supplies both the bytes and length of a manifest list of unknown size. A separate least-recently-used cache keeps at most 4 MiB and 1,024 non-Avro ranges per reader. Keys include the scoped URL, file size and exact byte interval. Readers copy the bytes before reuse. Failures and oversized ranges do not enter the cache. SQL runs on every call, including after a filter change. Concurrent misses can still issue separate requests.

## Cancellation

Each operation owns its signal. Connection setup ends after the catalog configuration loads. SQL cancellation covers table metadata, Avro, delete files and Parquet through the last consumed batch. Cache completed bytes instead of file handles bound to a previous query. Concurrent queries can cancel independently. A cached whole file can satisfy partial reads within the existing range budget.

## Optional HTTP range coalescing

The default transport requests exactly the ranges supplied by the reader. With `coalesceRanges: true`, a Parquet handle batches cache misses until the next microtask. It sorts them by offset and combines non-overlapping reads with gaps up to 32 KiB, limiting a combined request to 2 MiB and three times the requested bytes. The transport validates the response before splitting it and caches only requested slices. The extra bytes in gaps can outweigh the benefit of fewer requests.

For repeated pages on the same connection, try `connect(url, { sortCacheBytes: 32 * 1024 * 1024 })`. This also works with `connectCatalog` or per source. The default is zero. Each pinned reader keeps one completed index of decoded keys and stable ranks for both directions. Sorting another column or table can replace it. Equal keys keep scan order. Building the index can slow the first page and increase peak memory. The budget estimates retained index size, including string content. It does not cap process memory or temporary allocations.

Use a single table with a known live row count, plain columns or `*`, one unqualified int, long or string sort key and `LIMIT` from 1 to 4096 with optional `OFFSET`. An optional WHERE can compare a single unqualified string, int or long column to a matching literal with `=`, `<>`, `!=`, `<`, `<=`, `>` or `>=`. For example, use `SELECT * FROM "main.items" WHERE region = '13' ORDER BY id LIMIT 100 OFFSET 100`. Changing or clearing the condition builds a new index. Icebird prunes candidate ranges using the predicate. Ranking and page reads replay the same predicate and deferred column list so row positions refer to the same candidates even when the projection changes. The reader checks the predicate on candidates before ranking. The budget check uses the full row count. With a filter the reader grows the index as Icebird returns candidate batches. Unsupported queries and over-budget indexes use the regular SQL path. The reader still fetches missing display data. Range coalescing is independent.

Icebird 0.10.10 selects Bloom filters inside the scan after reading the footer. The transport cannot identify low-cardinality predicates from offsets alone. Keep the built-in policy until Icebird exposes a scan hook.

## Predicting static metadata paths

The read-only `icebergResolver(catalogUrl)` and SQL use the same pinned reader. Prediction defaults on for this resolver and off for SQL (`prefetchMetadata`). For a simple namespace and table, start bounded reads of `snap-1.avro` and `data.avro` alongside the table request. Use the bytes only for paths actually selected by Icebird. Other layouts may waste two reads. Large data manifests require a suffix request. A large list can require a size check and full read.

The optional store wrapper `metadataCache()` retains up to 16 completed entries of at most 256 KiB for 30 seconds. Its keys include store identity and commit. Use one cache per access scope and a fresh wrapper per request. Predictions belong to that request. Connection-level validated table metadata and the normal Parquet range cache keep their existing lifetimes.

## Reading shared snapshots

The pinned REST `metadata-location` can point to `catalog/shared/<id>/<schema>.<table>/metadata/v1.metadata.json` under the same dataset root. Verify the table name, inline location and manifest list path. The timestamp in the lowercase creation UUIDv7 must match the snapshot ID, sequence and update time. Keep using the selected catalog without resolving the original release. Shared tables have a single Iceberg v3 append snapshot. Struct, list and map fields are supported. Tables with deletion information or spatial fields use commit-specific locations.

Only `snap-1.avro` and `data.avro` may be read from that directory after validation. SQL scopes access to each table. A standalone `icebergResolver` grants access to all tables loaded through it. Use separate resolvers to isolate tables. Prediction can waste two requests per table started before the first shared response is validated. Subsequent table loads on that connection skip predictions.

The publisher must retain shared objects while references remain. Readers cannot verify this retention policy. Missing objects fail the read.
