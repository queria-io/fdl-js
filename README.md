# @queria-io/fdl

Resolve an [FDL](https://github.com/queria-io/fdl) package version and its direct dependencies to pinned Iceberg REST catalog URLs. The SDK has no runtime dependencies. Choose an Iceberg client to read the tables.

## Resolve a package

Install with `npm install @queria-io/fdl`. Version 0.36.0 removes the low-level readers from 0.35.0. Applications that still use them should pin `npm install --save-exact @queria-io/fdl@0.35.0` before updating dependencies.

```ts
import { resolve, versions } from "@queria-io/fdl";

const url = "https://data.queria.io/datasets/queria/reinfolib/";
const dataset = await resolve(url, {
  version: "^1.4",
});
console.log(dataset.version, dataset.commit, dataset.catalogUrl);

const metadata = await dataset.describe();
console.log(metadata.name, metadata.resources);

// Only request the full release history when needed.
console.log(await versions(url));
```

Pass an HTTP(S) dataset root without credentials, query or fragment. Omit `version` for the latest available release. Select a numeric release (`1.4.2`), a UUIDv7 commit, or a range. Supported ranges include `*`, `^1.4`, `~1.4`, `=1.4.2` and comparisons joined by commas or spaces (`>=1.4.0, <2`). The highest available matching version wins. For example, `^0.3.1` stops before 0.4.0. Explicitly selecting an expired or withdrawn release throws `ExpiredError`. An unlisted commit must have a readable description and returns an undefined version.

Resolving a published release reads only `datapackage.json`. The SDK derives a candidate Iceberg URL ending in `/rest/<commit>` without probing the endpoint or reading tables. The handle also exposes `id` when available, `manifestUrl` and the declared `hash`. Calling `versions(url, { fetch, token })` separately makes one request and returns releases in catalog order, including expired and withdrawn entries. The first call to `describe()` or `dependencies()` loads the pinned description. Both methods share this request and cache successful reads for the lifetime of the handle. Resolve again to check for updates or withdrawal. Descriptions support `datapackage-<commit>.json` and `commits/<commit>.json`. Only a 404 triggers the alternate path. On success, `manifestUrl` reflects the path used.

For a listed release, the SDK checks the SHA-256 of the description bytes against the release entry before parsing JSON. A missing digest or mismatch prevents reading the description. This requires Web Crypto (HTTPS or localhost in browsers). Use a trusted source for the release list. An unlisted commit has no reference hash, so the SDK checks its metadata and exposes `hash` as undefined. The SDK never downloads data files for verification.

## Direct dependencies

```ts
const upstream = await dataset.dependencies();
for (const dependency of Object.values(upstream)) {
  if (dependency) console.log(dependency.name, dependency.version, dependency.catalogUrl);
}
```

Entries are keyed by their local names in the published manifest's `fdl:dependencies`. Each exposes the dataset ID, root URL, version, commit and declared hash. HTTP(S) pins include a candidate catalog URL. Local `file://` pins have no catalog URL and the SDK never opens local files. A package without data dependencies returns an empty object. External identifier definitions stay in the description.

The publisher has already locked these versions. The SDK reads the pins without fetching upstream packages, verifying their hashes or checking their current availability. To follow another level, validate the upstream HTTP(S) URL and call `resolve(dependency.url, { version: dependency.commit })` with that host's credentials.

## Read a table with an Iceberg client

For example, install Icebird separately and pass the public catalog URL to it.

```ts
import { restCatalogConnect, restCatalogLoadTable } from "icebird";

const catalog = await restCatalogConnect({ url: dataset.catalogUrl });
const table = await restCatalogLoadTable(catalog, { namespace: "real_estate", table: "land_prices" });
console.log(table.metadata.location);
```

For private packages, pass `{ token, fetch }` to `resolve()` as needed. The fetch function receives the absolute URL and RequestInit. Preserve headers and reject redirects. Use HTTPS for credentials. The token applies only to package requests. Configure access separately in your Iceberg client.

## Migration and development

Version 0.36.0 exports only the root entry point. Replace the former SQL subpath or low-level readers with a separate Iceberg client. Precision, filters, deletion handling and result formats depend on that client. Validate decimal and timestamp behavior before migrating. SQL OFFSET does not identify physical row positions. Keep position indexes tied to their exact snapshot and data files.

Run `pnpm install --frozen-lockfile`, `pnpm check`, `pnpm typecheck`, `pnpm test:sdk` and `pnpm build`. Run `pnpm test:sql` for the repository-only experiment in `experiments/sql`. The full suite runs with `pnpm test`.

## Staging a release

Run `Stage npm release` manually from `main`. Enter the base version as `X.Y.Z` without a suffix. Leave the commit blank to use the main commit at dispatch, or supply a full lowercase commit SHA from its history. The selected source must pass the current package export checks.

| Channel | Example base | Version staged |
| --- | --- | --- |
| `next` (default) | `0.37.0` | `0.37.0-next.0`, then `0.37.0-next.1` after publication |
| `latest` (explicit) | `0.37.0` | `0.37.0` |

The base must exceed all published stable versions. Each preview uses one more than the largest published `next.N` for that base. Pending approvals are absent from the published history. Finish or discard a pending stage before requesting another preview of the same base.

The workflow sets the version and tag in a temporary checkout, tests the packed SDK and stages that same tarball. No version bump commit is required. Check the source SHA, version and channel in the run summary before approving each publication separately on npm. Install a published preview with `npm install @queria-io/fdl@next`.
