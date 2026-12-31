# SQL experiment

This repository-only experiment preserves the Icebird and Squirreling query path for testing. The published SDK excludes this directory. Run the suite from the repository root.

```sh
pnpm install --frozen-lockfile
pnpm test:sql
```

The tests use a local fetch stub and the shared snapshots under `test/fixture`. The `rest-repo` fixture covers version pinning, schema evolution and deletes. The `precise` fixture includes DuckDB reference IDs for 53 predicates. Both snapshots are checked in, so running the suite requires no live dataset or DuckDB installation.

To try another query, add a case in [test/sql.test.ts](test/sql.test.ts) using the existing `select` helper for `"main.precise"`. The experiment exposes `connect` in [src/sql.ts](src/sql.ts). Each query result supports a single call to `toArray()`, `toColumns()` or `batches()`.

Exact comparisons use integer decimals and epoch microseconds. Projection returns decimal strings and millisecond Dates. Unsupported operations such as SUM and AVG on exact columns throw. The exact scan reads projected columns without predicate pruning.
