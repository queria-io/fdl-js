# FDL JS package reader

[日本語](package-reader.ja.md) · [Usage](../README.md)

## Decision

An application can open several tables at the same dataset version, even if the publisher releases a new version between reads. FDL JS resolves the package once and gives the application a pinned Iceberg REST catalog URL. A caller who already has that URL can use an Iceberg client directly.

The [FDL CLI](https://github.com/queria-io/fdl) creates commits, locks inputs, publishes releases and manages retention. Keep the JavaScript resolver read-only and free of runtime dependencies. Vocabulary, analysis, visualization and search can use the resolved package independently. The resolver does not need to load a SQL engine, a file decoder or a rendering library.

## What a reader can rely on

1. Resolve a dataset root and a release selector once. Exclude unavailable releases. An explicit unavailable version must fail. Return the selected version, commit and `<root>/rest/<commit>`. A dataset commit groups tables that can each have their own snapshot ID. Resolve again to follow updates.
2. An Iceberg client uses that same catalog for every table. It gets field IDs, physical types, files, statistics and deletes from Iceberg. If the catalog is missing or inconsistent, report the failure. Reading raw Parquet paths could expose deleted rows. A missing table must remain distinguishable from an empty table.
3. Load the pinned description on demand for documentation, constraints, provenance and dependencies. FDL reuses useful Data Package properties without claiming full Data Package 2.0 compliance. A table needs neither `path` nor `fdl:files` in its description. Document paths still identify document content. Keep the catalog URL on the resolved dataset. Repeating it in each table would give readers several places to look for the same endpoint.
4. Read direct dependencies at the commits recorded by the publisher. Keep their identities, versions, URLs and declared hashes available. Listing the pins neither contacts upstream hosts nor proves integrity. Following a dependency requires a separate trust decision and credentials for its root. Never embed tokens in catalog URLs or forward package credentials to another root.

Use standards where they give readers an interoperable representation. Keep the new format independent of legacy layouts. A generic tabular export, if needed, must expose actual table data after deletes.

## Implementation checkpoints

- The [package](../package.json) exports a single entry point with no runtime dependencies. Use `versions()` to list releases and `resolve()` to pin a commit. SQL lives in a [repository-only experiment](../experiments/sql/README.md) and is excluded from the npm package.
- The [resolver](../src/repo.ts) needs only the version list for a listed release. It derives the Iceberg REST URL without probing the catalog. For an unlisted commit, it reads the description immediately to check the commit and its availability. There is no published hash to compare in that case.
- `describe()` and `dependencies()` share one cached description. For a listed release, the resolver verifies the description bytes against the published SHA-256 before parsing. It tries the alternate path between `datapackage-<commit>.json` and `commits/<commit>.json` only after HTTP 404.
- `dependencies()` returns direct pins, including declared hashes. It never requests upstream descriptions or follows transitive dependencies.

For the next format, the publisher and reader still need to agree on version list fields and description locations.

## Acceptance checks for the next format

- [ ] Publish two local versions with a regular table, an empty table with a schema and a table with deleted rows. Resolve the first version and change the latest version between table reads. The original URL must return the first version throughout. A fresh resolution must see the second.
- [ ] Give two independent Iceberg clients only the pinned URL. Block the FDL version list and description. Compare values, counts, the empty table's schema and the identities of deleted rows for both versions. Break the catalog and check that neither client switches to raw data.
- [ ] Test descriptions without table paths or physical file lists. Verify that direct dependencies retain their original commits when upstream releases change. Inspect requests for unexpected hosts, redirects and credential leaks.
- [ ] Test the packed resolver in a clean project without optional readers. Record browser and worker results separately from local tests.

## Local evidence

The resolver test in [repo.test.ts](../test/repo.test.ts) supplies a description with three logical tables and a document. After the latest release changes, the old handle still fetches its pinned description. The table entries have no file lists or paths.

The local distribution check in the FDL repository (`tools/pinned-catalog`) used the resolver at 16e8857. Fresh resolution returned the second commit. With the version list and descriptions offline, DuckDB 2.0.1 and Icebird 0.10.10 SQL read both versions correctly. Direct `icebergRead` rejected the empty table despite successful schema lookup. Keep that failure visible. These checks use the existing writer and do not establish browser or worker compatibility.
