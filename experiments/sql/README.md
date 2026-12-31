# SQL across independent packages

The [SDK](../../README.md) supports joins across FDL packages via `connect({ alias: source })`. Use this adapter only for generic REST catalogs and existing Icebird contexts. This experiment stays outside the npm tarball. Run `pnpm test:sql` from the repository root.

## Multiple REST catalogs

[queryCatalogs](src/catalogs.ts) accepts a map of aliases to REST catalog URLs or existing Icebird REST contexts. Use quoted names such as `"alias.namespace.table"`. The adapter parses SQL once with Squirreling, opens only referenced catalogs, shares each URL connection within the query, then passes Icebird data sources to Squirreling for execution. Call `collect(result)` to materialize the rows. Pass existing contexts to reuse connections across queries. Object storage access can be configured separately via `resolvers[alias]`.

Run the [three-table example](municipalities.mjs) from the repository root with Node 24 and network access:

```sh
pnpm build
pnpm dlx tsx experiments/sql/municipalities.mjs
```

The example checks 1,918 distinct local government codes including 62 in Tokyo.

## Private FDL catalogs

Pass a separate endpoint object per credential. Reuse the same object to share a connection. This form requires a pinned FDL URL. The token and injected fetch apply to requests under the corresponding dataset root, including object reads. A custom resolver takes over object access for its alias.

```ts
const result = await queryCatalogs({
  catalogs: {
    a: { url: first.catalogUrl, token: firstToken, fetch: firstFetch },
    b: { url: second.catalogUrl, token: secondToken, fetch: secondFetch },
  },
  signal: controller.signal,
  query: 'SELECT t.n FROM "a.geo.town" t JOIN "b.main.precise" p ON t.n=p.id',
});
```

Cancellation applies to configuration and table loads, SQL and the built-in FDL object reader. External resolvers manage their own cancellation. The adapter rejects references to DECIMAL and timestamp columns before scanning, including direct projections and SELECT * containing these types. Selecting other columns and COUNT(*) still work. For exact comparisons within one package use the SDK.
