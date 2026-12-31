# FDL JS package reader

[日本語](package-reader.ja.md) · [Usage](../README.md)

## Decision

An application can open several tables at the same dataset version, even if the publisher releases a new version between reads. FDL JS resolves the package once and gives the application a pinned Iceberg REST catalog URL. A caller who already has that URL can use an Iceberg client directly.

The [FDL CLI](https://github.com/queria-io/fdl) creates commits, locks inputs, publishes releases and manages retention. FDL JS provides a read-only package resolver (`resolve()`) and adds SQL to the same resolved package with `connect()`.

## What a reader can rely on

1. Resolve a dataset root and a release selector once. Exclude unavailable releases. An explicit unavailable version must fail. Return the selected version, commit and `<root>/rest/<commit>`. A dataset commit groups tables that can each have their own snapshot ID. Resolve again to follow updates.
2. An Iceberg client uses that same catalog for every table. It gets field IDs, physical types, files, statistics and deletes from Iceberg. If the catalog is missing or inconsistent, report the failure. Reading raw Parquet paths could expose deleted rows. A missing table must remain distinguishable from an empty table.
3. Load the pinned description on demand for documentation, constraints, provenance and dependencies. FDL reuses useful Data Package properties without claiming full Data Package 2.0 compliance. Table descriptions omit both `path` and `fdl:files`. Document paths still identify document content. Keep the catalog URL on the resolved dataset. Repeating it in each table would give readers several places to look for the same endpoint.
4. Read direct dependencies at the commits recorded by the publisher. Keep their identities, versions, URLs and declared hashes available. Listing the pins neither contacts upstream hosts nor proves integrity. Following a dependency requires a separate trust decision and credentials for its root. Never embed tokens in catalog URLs or forward package credentials to another root.

## SQL execution

A listed version requires only the release list and REST configuration to connect. To skip the release list, pass the trusted pinned URL to `connectCatalog()`. This bypasses release status checks. Only a fetched `datapackage-<commit>.json` with a published digest is hash-verified. There is no legacy path retry.

Squirreling parses SQL and identifies tables. The SDK loads their REST metadata concurrently, checks the pinned catalog location and shares an Avro cache per connection. Icebird supplies the table sources to Squirreling. For exact decimal and timestamp comparisons the SDK uses Iceberg manifests and deletion information with Hyparquet to preserve integer values before conversion. This path skips a file by the bounds in its manifest entry and a row group by its Parquet statistics, for conditions joined by AND that compare a column with a literal. It compares strings for equality only, and decimals only against manifest bounds, since Parquet statistics arrive rounded. It reads footers ahead, eight files at a time, and keeps the order of the files. It takes a single SELECT, and a join only ON a condition with named columns, where each exact column name belongs to one of the joined tables. A timestamp that the outermost SELECT only lists stays on the Icebird path, since both paths return the same Date. Unsupported arithmetic and aggregates on exact columns fail. Timestamp projection into Date loses sub-millisecond precision.

[Runtime checks](../test/v2/README.md) cover two releases, a join, deletes and an empty schema-bearing table.

## Cross-package SQL

`connect({ alias: source })` fixes a commit for every source at connection time. The connection exposes those handles in `datasets`. These snapshots are independent. To reproduce a coordinated release, select the direct pins of one trusted parent using `{ from: parent, dependency: name }`. Match the upstream release by commit, version, declared hash and ID when present. No recursive traversal or fallback to latest occurs.

The router validates aliases before table reads. Each table uses its own catalog, authentication, dataset boundary and Avro cache. Reusing one source object shares a reader. A dependency requires a matching `trustedRoot` before receiving a custom fetch or token. SQL runs locally in a single Squirreling plan with the same exact comparison checks as single-package queries.

## Repeated reads

Each pinned catalog keeps validated table metadata and Icebird's Avro cache. One GET supplies both the bytes and length of a manifest list of unknown size. A separate least-recently-used cache keeps at most 4 MiB and 1,024 non-Avro ranges per reader. Keys include the scoped URL, file size and exact byte interval. Readers copy the bytes before reuse. Failures and oversized ranges do not enter the cache. SQL runs on every call, including after a filter change. Concurrent misses can still issue separate requests.

## HTTP reads in an Icebird scan

For projected equality and IN scans over files larger than 512 KiB, inspect the Parquet footer per row group. Omit the optional Bloom lookup for a predicate column when its recorded distinct count is 1–64 and there are at least 32 rows per distinct value. A low count does not prove that a value occurs. Statistics, page indexes, delete handling and row predicates still apply. Missing or high counts retain the regular Bloom policy.

For these dense scans, combine nearby projected column chunks within one row group on demand. Leave sparse scans, nested projections and projections with offset indexes on the original range path. Limit gaps to 32 KiB and merged spans to 2 MiB and three times the total projected chunk size. A scan retains up to four recent span promises. These limits concern planned ranges. Actual bytes may increase when later columns go unused. Exact decimal and timestamp scans keep their separate reader.

Icebird 0.10.10 has no scan injection option. The build redirects imports in local copies of its data source and reader, preserving the upstream license. Tests use the same adapter. Recheck the adapter on dependency upgrades and remove it when a scan hook is available.
