# FDL file reader

Use `@queria-io/fdl` for SQL and version selection. Import `@queria-io/fdl/files` for range stores, physical inventories and Parquet reads. Import `@queria-io/fdl/mirror` only in Node.js. All three entry points ship in the same npm package.

```js
import { httpStore, open, readTable } from "@queria-io/fdl/files";
const store = httpStore("https://example.org/sample/");
const version = await open(store, "1.0.1", ["main.sales"]);
const rows = await readTable(store, version, "main.sales", { columns: ["id"] });
```

The version selector shares the SDK resolver. The store also accepts a pinned commit descriptor with no list. A listed withdrawal or expiration always wins. Only request the tables you use. An omitted table's unloaded file list raises an error. An empty table has a loaded list with no entries.

For lazy reads, use `open(store, "latest", [])` and then `resolveTableFiles(store, version, "main.sales", { maxDeletedRows: 100000 })`. This resolves the pinned inventory without another version lookup. The optional budget caps the total declared vector positions before decoding each vector. The metadata and vector budgets raise `InventoryLimitError`.

Hyparquet reads Parquet metadata and scans row groups. The adapter handles field IDs, range caching and delete positions. The snapshot reader loads at most four tables at once, with a 32 MiB binary metadata budget per table. It checks snapshot counts, table scope and deletion-vector targets. A legacy descriptor can supply the file list directly. When it has deletes and a REST table, the reader verifies the files against Iceberg and uses Puffin positions. Without a REST table it uses the legacy position-delete file.

`mirror(url, directory)` in `@queria-io/fdl/mirror` copies data, assets, profiles and the metadata used to reopen the selected version. It saves the original list last. It does not archive every version, copy the DuckLake database or reproduce the full REST service. Use one writer per directory. `parquetRelation(directory, files)` produces a DuckDB relation for a nonempty list and excludes deleted rows file by file. For position deletes, keep DuckDB’s default `preserve_insertion_order=true`. Unordered scans and inconsistent delete positions raise errors.

The Icebird dependency imports a Snappy implementation that initializes WebAssembly on module load. For Workers builds that disallow this, defer Snappy initialization in hyparquet-compressors 1.1.6. The range reader uses pure JS for zstd.

For object copies, call `tableObjects(store, version, "main.sales")` after opening with an empty table list. This lists object keys and sizes without decoding deletion vectors. Use the row reader to apply deletes.

## Index builds

For an online index build, use the FDL source shipped with static-db-builder 0.27.0 and its supported FDL JS peer (0.37.x). The source resolves the release and attaches the pinned Iceberg catalog to DuckDB. It handles listed legacy descriptors under `commits/`. Neither optional entry point is needed.

```js
import { fdl } from "static-db-builder/source/fdl";
const source = fdl("https://example.org/sample/", { schema: "main", version: "1.0.1" });
```

The [low-level example](../examples/sdb.mjs) illustrates catalog attachment for custom integrations. It requires a descriptor supported by `describe()`.

Use the mirror when an offline job needs local files or repeated remote scans would exceed a request limit. A build that reads local Parquet with DuckDB can use both entry points: `fileStore` and `parquetRelation` from `/mirror`, and `open` and `tableFiles` from `/files`. A copy-only script needs just `mirror`. Store the mirror outside the deployed client. The generated index can be served without either entry point.

Run `pnpm test:files` and `python test/files/mirror.py` with DuckDB installed.
