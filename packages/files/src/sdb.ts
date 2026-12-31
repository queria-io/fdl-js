import { open } from "./repo.js";
import { httpStore } from "./store.js";

type Connection = {
  run(sql: string): Promise<unknown>;
  runAndReadAll(sql: string): Promise<{ getRows(): unknown[][] }>;
};

function identifier(value: string) {
  if (!/^[A-Za-z_][A-Za-z_0-9]*$/.test(value)) throw Error("Invalid identifier: " + value);
  return value;
}

/** Pass SDB's public describeSource function so the build uses its own type mapping and DuckDB. */
export function fdlSource<DB extends Connection, Schema>(
  describe: (db: DB, relation: string) => Promise<Schema>,
) {
  return (
    url: string,
    { version, schema = "main" }: { version?: string; schema?: string } = {},
  ) => {
    const root = new URL(url);
    if (
      !/^https?:$/.test(root.protocol) ||
      root.search ||
      root.hash ||
      root.username ||
      root.password
    )
      throw Error("Expected an HTTP dataset root");
    if (!root.pathname.endsWith("/")) root.pathname += "/";
    identifier(schema);
    if (version === "") throw Error("Missing FDL version");

    return {
      async snapshot({
        db,
        table,
        requested,
      }: {
        db: DB;
        table?: string;
        requested: readonly string[];
      }) {
        if (!table) throw Error("Missing table");
        // Resolve the descriptor once. DuckDB reads the snapshot and applies position deletes.
        const release = await open(httpStore(root.href), version, []);
        const endpoint = new URL("rest/" + release.commit, root).href.replaceAll("'", "''");
        await db.run("INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs");
        await db.run(
          `ATTACH 'sdb_source' AS "sdb_source" (TYPE iceberg, ENDPOINT '${endpoint}', AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none')`,
        );
        const rows = await db.runAndReadAll(
          `SELECT table_name, table_type FROM information_schema.tables WHERE table_catalog='sdb_source' AND table_schema='${schema}'`,
        );
        const available = new Map(rows.getRows().map(([name, kind]) => [String(name), kind]));
        const tables: Record<string, { relation: string; schema: Schema; stored: boolean }> =
          Object.create(null);
        for (const name of new Set([table, ...requested])) {
          if (!available.has(name)) continue;
          const relation = `sdb_source."${schema}"."${identifier(name)}"`;
          tables[name] = {
            relation,
            schema: await describe(db, relation),
            stored: available.get(name) === "BASE TABLE",
          };
        }
        return { primary: table, version: release.commit, createdAt: release.created, tables };
      },
    };
  };
}
