# FDL file reader

Use this separate package for a range store, Parquet footer cache, or a local mirror. Use the main SDK for SQL. This package is private to the build and has no npm release. Install the pinned Git subdirectory with pnpm 10 and lifecycle scripts enabled. The prepare step compiles TypeScript. An install with scripts disabled cannot initialize this package.

```js
import { httpStore, open, readTable } from "@queria-io/fdl-files";
const store = httpStore("https://example.org/sample/");
const version = await open(store, "1.0.1", ["main.sales"]);
const rows = await readTable(store, version, "main.sales", { columns: ["id"] });
```

The version selector uses the published FDL SDK. The store also accepts a pinned commit descriptor with no list. A listed withdrawal or expiration always wins. Only request the tables you use. An omitted table's unloaded file list raises an error. An empty table has a loaded list with no entries.

For lazy reads, use `open(store, "latest", [])` and then `resolveTableFiles(store, version, "main.sales", { maxDeletedRows: 100000 })`. This resolves the pinned inventory without another version lookup. The optional budget caps the total declared vector positions before decoding each vector. The metadata and vector budgets raise `InventoryLimitError`.

The range reader, field-ID projection, decimal conversion and footer cache come from this repository's v0.35.0 tag. The package does not depend on 0.35. The snapshot reader loads at most four tables at once, with a 32 MiB binary metadata budget per table. It checks snapshot counts, table scope and deletion-vector targets. A legacy descriptor can supply the file list directly. When it has deletes and a REST table, the reader verifies the files against Iceberg and uses Puffin positions. Without a REST table it uses the legacy position-delete file.

`mirror(url, directory)` in `@queria-io/fdl-files/node` copies data, assets, profiles and the metadata used to reopen the selected version. It saves the original list last. It does not archive every version, copy the DuckLake database or reproduce the full REST service. Use one writer per directory. `parquetRelation(directory, files)` produces a DuckDB relation for a nonempty list and excludes deleted rows file by file. For position deletes, keep DuckDB’s default `preserve_insertion_order=true`. Unordered scans and inconsistent delete positions raise errors.

The Icebird dependency imports a Snappy implementation that initializes WebAssembly on module load. For Workers builds that disallow this, defer Snappy initialization in hyparquet-compressors 1.1.6. The range reader uses pure JS for zstd.

From the repository root run `pnpm --dir packages/files install --frozen-lockfile` and `pnpm --dir packages/files test`. The tests reuse the two published snapshots in test/v2/fixture.

## Static DB indexes

Use the SDB build API to map DuckDB column types. The adapter resolves the selected package once and attaches its pinned Iceberg REST catalog. It requires the DuckDB iceberg and httpfs extensions at build time. The application does not need the optional SDK peer of SDB's built-in FDL plugin.

```ts
import { describeSource } from "static-db-builder/build";
import { fdlSource } from "@queria-io/fdl-files/sdb";

const fdl = fdlSource(describeSource);
const source = fdl("https://example.org/sample/", { schema: "main", version: "1.0.0" });
```
