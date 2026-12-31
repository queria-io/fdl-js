import { resolve } from "@queria-io/fdl";
function identifier(value) {
  if (!/^[A-Za-z_][A-Za-z_0-9]*$/.test(value)) throw Error("Invalid identifier: " + value);
  return value;
}
/** Pass SDB's public describeSource function so the build uses its own type mapping and DuckDB. */
export function fdlSource(describe) {
  return (url, { version, schema = "main" } = {}) => {
    identifier(schema);
    if (version === "") throw Error("Missing FDL version");
    return {
      async snapshot({ db, table, requested }) {
        if (!table) throw Error("Missing table");
        // Resolve the descriptor once. DuckDB reads the snapshot and applies position deletes.
        const release = await resolve(url, { version });
        const { created } = await release.describe();
        const endpoint = release.catalogUrl.replaceAll("'", "''");
        await db.run("INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs");
        await db.run(
          `ATTACH 'sdb_source' AS "sdb_source" (TYPE iceberg, ENDPOINT '${endpoint}', AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none')`,
        );
        const rows = await db.runAndReadAll(
          `SELECT table_name, table_type FROM information_schema.tables WHERE table_catalog='sdb_source' AND table_schema='${schema}'`,
        );
        const available = new Map(rows.getRows().map(([name, kind]) => [String(name), kind]));
        const tables = Object.create(null);
        for (const name of new Set([table, ...requested])) {
          if (!available.has(name)) continue;
          const relation = `sdb_source."${schema}"."${identifier(name)}"`;
          tables[name] = {
            relation,
            schema: await describe(db, relation),
            stored: available.get(name) === "BASE TABLE",
          };
        }
        return { primary: table, version: release.commit, createdAt: created, tables };
      },
    };
  };
}
