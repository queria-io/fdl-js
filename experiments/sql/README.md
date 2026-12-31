# SQL across independent packages

The [SDK](../../README.md) supports joins within a single pinned package. This experiment stays outside the npm tarball. Run `pnpm test:sql` from the repository root.

## Multiple REST catalogs

[queryCatalogs](src/catalogs.ts) accepts a map of aliases to REST catalog URLs or existing Icebird REST contexts. Use quoted names such as `"alias.namespace.table"`. The adapter parses SQL once with Squirreling, opens only referenced catalogs, shares each URL connection within the query, then passes Icebird data sources to Squirreling for execution. Call `collect(result)` to materialize the rows. Pass existing contexts to reuse connections across queries. Object storage access can be configured separately via `resolvers[alias]`.

Run the [three-table example](municipalities.mjs) from the repository root with Node 24 and network access:

```sh
pnpm build
node experiments/sql/municipalities.mjs
```

The example checks 1,918 distinct local government codes including 62 in Tokyo. The adapter accepts trusted REST catalogs and uses Icebird's native value conversions. The exact decimal and timestamp handling in the SDK does not apply here. Only the example imports the package resolver.
