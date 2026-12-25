// The statement that attaches a version of a dataset in DuckDB. Nothing here runs DuckDB: the caller
// runs the statement wherever its DuckDB is (WASM, Node, a server)
import type { Version } from "./repo.js";

const literal = (s: string) => `'${s.replaceAll("'", "''")}'`;
const identifier = (s: string) => `"${s.replaceAll('"', '""')}"`;

/**
 * The ATTACH statement that reads one version of the dataset at url under a name, through the static
 * Iceberg REST catalog that FDL writes on object storage. DuckDB needs its iceberg extension loaded
 */
export const attachSql = (name: string, url: string, { commit }: Pick<Version, "commit">): string =>
  `ATTACH ${literal(name)} AS ${identifier(name)} (TYPE iceberg, ` +
  `ENDPOINT ${literal(`${url.endsWith("/") ? url : `${url}/`}rest/${commit}`)}, ` +
  `AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none')`;
