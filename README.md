# @queria-io/fdl

Resolve an [FDL](https://github.com/queria-io/fdl) package version and its direct dependencies to pinned Iceberg REST catalog URLs. The SDK has no runtime dependencies. Choose an Iceberg client to read the tables.

## Resolve a package

This branch targets `0.36.0-next.0`. After preview publication, install with `npm install @queria-io/fdl@next`.

```ts
import { resolve } from "@queria-io/fdl";

const dataset = await resolve("https://data.queria.io/datasets/queria/reinfolib/", {
  version: "^1.4",
});
console.log(dataset.version, dataset.commit, dataset.catalogUrl);

const metadata = await dataset.describe();
console.log(metadata.name, metadata.resources);
```

Pass an HTTP(S) dataset root without credentials, query or fragment. Omit `version` for the latest available release. Use a release such as `1.4.2`, an FDL caret range such as `^1` or `^1.4`, or a commit ID. Ranges stay within the requested major. Explicitly selecting an expired or withdrawn release throws `ExpiredError`. An unlisted commit must have a readable description and returns an undefined version.

Resolving a published release reads only `datapackage.json`. The catalog URL ends in `/rest/<commit>`. No table files are requested. The first call to `describe()` or `dependencies()` loads the pinned description. Both methods share this request and cache successful reads for the lifetime of the handle. Resolve again to check for updates or withdrawal. Descriptions support `datapackage-<commit>.json` and `commits/<commit>.json`. Only a 404 triggers the alternate path.

## Direct dependencies

```ts
const upstream = await dataset.dependencies();
for (const dependency of Object.values(upstream)) {
  if (dependency) console.log(dependency.name, dependency.version, dependency.catalogUrl);
}
```

Entries are keyed by their local names in the published manifest's `fdl:dependencies`. Each exposes the dataset ID, normalized HTTP(S) root URL, version, commit, declared hash and pinned catalog URL. A package without data dependencies returns an empty object. External identifier definitions stay in the description.

The publisher has already locked these versions. The SDK reads the pins without fetching upstream packages, verifying their hashes or checking their current availability. To follow another level, validate the upstream URL and call `resolve(dependency.url, { version: dependency.commit })` with that host's credentials.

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

The preview exports only the root entry point. Replace the former SQL subpath or low-level readers with a separate Iceberg client. Precision, filters, deletion handling and result formats depend on that client. Validate decimal and timestamp behavior before migrating. SQL OFFSET does not identify physical row positions. Keep position indexes tied to their exact snapshot and data files.

Run `pnpm install --frozen-lockfile`, `pnpm check`, `pnpm typecheck`, `pnpm test:sdk` and `pnpm build`. Run `pnpm test:sql` for the repository-only experiment in `experiments/sql`. The full suite runs with `pnpm test`. The manual preview workflow stages only `0.36.0-next.N` with the npm tag `next`.
