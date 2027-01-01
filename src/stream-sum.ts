import {
  asyncRow,
  executeSql,
  type ExecuteSqlOptions,
  type ScannableDataSource,
  type SelectStatement,
  type SqlPrimitive,
  type Statement,
  type WithStatement,
} from "squirreling";
import { FdlError } from "./repo.js";

type Row = Record<string, SqlPrimitive>;
export function unsupported(): never {
  throw new FdlError("Unsupported SQL for exact precision in DECIMAL SUM");
}

// Include the type and length so NULL, "null", 1, 1n and embedded delimiters
// cannot collapse into the same composite key.
function component(value: SqlPrimitive) {
  if (value === null) return "N";
  if (typeof value === "string") return "S" + value.length + ":" + value;
  if (typeof value === "boolean") return value ? "T" : "F";
  if (typeof value === "number") return "D" + value + ";";
  if (typeof value === "bigint") return "I" + value + ";";
  if (value instanceof Date) return "A" + value.getTime() + ";";
  return unsupported();
}

// Split a validated aggregate at the SELECT that owns SUM. Squirreling
// evaluates the projected input (including predicates and previous CTEs)
// and performs ordering, limits and any outer projections on the totals.
export function streamSum(stage: SelectStatement, ctes: WithStatement["ctes"], relation: string) {
  const input = structuredClone(stage);
  input.groupBy = [];
  input.orderBy = [];
  delete input.offset;
  delete input.limit;
  const columns: string[] = [];
  const totals: string[] = [];
  const constants: Row = Object.create(null);
  const keys = new Map<string, string>();
  const dimensions: string[] = [];
  for (const key of stage.groupBy) {
    if (key.type !== "identifier") unsupported();
    keys.set(key.name.toLowerCase(), "");
  }
  for (const col of input.columns) {
    if (col.type !== "derived") unsupported();
    const { expr, alias } = col;
    const name = alias ?? (expr.type === "identifier" ? expr.name : undefined);
    if (!name || name === "__proto__") unsupported();
    columns.push(name);
    if (
      expr.type === "function" &&
      expr.funcName.toUpperCase() === "SUM" &&
      expr.args[0]?.type === "identifier"
    ) {
      col.expr = expr.args[0];
      totals.push(name);
    } else if (expr.type === "literal") constants[name] = expr.value;
    else if (expr.type === "identifier" && keys.has(expr.name.toLowerCase())) {
      keys.set(expr.name.toLowerCase(), name);
      dimensions.push(name);
    } else unsupported();
  }
  // Project grouping keys even when the caller only requests the total.
  const groupNames: string[] = [];
  for (const key of stage.groupBy) {
    if (key.type !== "identifier") unsupported();
    let name = keys.get(key.name.toLowerCase());
    if (!name) {
      name = "__group" + groupNames.length;
      while (columns.some((c) => c.toLowerCase() === name)) name += "_";
      input.columns.push({ ...key, type: "derived", expr: key, alias: name });
    }
    groupNames.push(name);
  }
  const query: Statement = ctes.length
    ? { type: "with", ctes, query: input, positionStart: 0, positionEnd: input.positionEnd }
    : input;
  const pos = { positionStart: stage.positionStart, positionEnd: stage.positionEnd };
  stage.from = { ...pos, type: "table", table: relation, alias: stage.from?.alias };
  stage.columns = [{ ...pos, type: "star" }];
  stage.groupBy = [];
  delete stage.where;
  const empty = () => {
    const row: Row = { ...constants };
    for (const name of totals) row[name] = null;
    return row;
  };
  return (tables: ExecuteSqlOptions["tables"], signal?: AbortSignal): ScannableDataSource => {
    async function* rows() {
      const groups = new Map<string, Row>();
      if (!groupNames.length) groups.set("", empty());
      const values: Row = Object.create(null);
      for await (const row of executeSql({ tables, query, signal }).rows()) {
        signal?.throwIfAborted();
        let id = "";
        for (const key of groupNames) {
          values[key] = row.resolved ? row.resolved[key] : await row.cells[key]();
          id += component(values[key]);
        }
        let bucket = groups.get(id);
        if (!bucket) {
          bucket = empty();
          for (const name of dimensions) {
            bucket[name] = Object.hasOwn(values, name)
              ? values[name]
              : row.resolved
                ? row.resolved[name]
                : await row.cells[name]();
          }
          groups.set(id, bucket);
        }
        for (const name of totals) {
          const value = row.resolved ? row.resolved[name] : await row.cells[name]();
          if (value === null) continue;
          const sum = bucket[name] ?? 0n;
          if (typeof value !== "bigint" || typeof sum !== "bigint")
            throw new FdlError("Lost precision in SUM");
          bucket[name] = sum + value;
        }
      }
      for (const bucket of groups.values()) {
        signal?.throwIfAborted();
        yield asyncRow(bucket, columns);
      }
    }
    return { columns, scan: () => ({ appliedWhere: false, appliedLimitOffset: false, rows }) };
  };
}
