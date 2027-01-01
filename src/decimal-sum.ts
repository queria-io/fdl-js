import type { Statement, SqlPrimitive } from "squirreling";
import { FdlError } from "./repo.js";
import { fixed } from "./decimal.js";

// Squirreling's SUM coerces to Number. Keep the unscaled integers in ARRAY_AGG
// until projection. A pending total must never enter another SQL expression.
type Value = { scale: number; total: boolean } | "timestamp" | undefined;
type Scope = Map<string, Value>;

function unsupported(): never {
  throw new FdlError("Unsupported SQL for exact precision in DECIMAL SUM");
}

export function decimalSumPlan(
  statement: Statement,
  fields: Set<string>,
  exact: (name: string) => { scale: number } | "timestamp" | undefined,
) {
  const base: Scope = new Map();
  for (const name of fields) {
    const kind = exact(name);
    base.set(name, kind && kind !== "timestamp" ? { ...kind, total: false } : kind);
  }
  let summed = false;
  const read = (node: Statement, scopes: Map<string, Scope>): Scope => {
    if (node.type === "with") {
      const local = new Map(scopes);
      for (const cte of node.ctes) {
        const name = cte.name.toLowerCase();
        if (local.has(name)) unsupported();
        local.set(name, read(cte.query, local));
      }
      return read(node.query, local);
    }
    if (node.type !== "select" || !node.from || node.joins.length || node.distinct || node.having)
      unsupported();
    const input =
      node.from.type === "table"
        ? (scopes.get(node.from.table.toLowerCase()) ?? base)
        : node.from.type === "subquery"
          ? read(node.from.query, scopes)
          : unsupported();
    const output: Scope = new Map();
    const add = (name: string, value: Value) => {
      const key = name.toLowerCase();
      if (output.has(key)) unsupported();
      output.set(key, value);
    };
    const lookup = (name: string) => {
      const key = name.toLowerCase();
      if (!input.has(key)) unsupported();
      return input.get(key);
    };
    // Only ordinary columns may affect filtering, grouping or row order.
    const ordinary = (part: unknown): void => {
      if (!part || typeof part !== "object") return;
      if ("type" in part) {
        if (part.type === "identifier" && "name" in part) {
          const key = String(part.name).toLowerCase();
          if (output.get(key) || input.get(key) || (!input.has(key) && !output.has(key)))
            unsupported();
        }
        if (["select", "with", "compound", "star", "cast"].includes(String(part.type)))
          unsupported();
      }
      for (const child of Object.values(part)) ordinary(child);
    };
    for (const col of node.columns) {
      if (col.type === "star") {
        for (const [key, value] of input) add(key, value);
        continue;
      }
      const { expr, alias } = col;
      if (expr.type === "identifier") {
        add(alias ?? expr.name, lookup(expr.name));
        continue;
      }
      if (!alias) unsupported();
      if (expr.type === "function" && expr.funcName.toUpperCase() === "SUM") {
        const [arg] = expr.args;
        if (expr.args.length !== 1 || arg.type !== "identifier" || expr.filter || expr.distinct)
          unsupported();
        const value = lookup(arg.name);
        if (!value || value === "timestamp" || value.total) unsupported();
        expr.funcName = "ARRAY_AGG";
        summed = true;
        add(alias, { ...value, total: true });
      } else if (
        expr.type === "window" &&
        expr.funcName.toUpperCase() === "LAG" &&
        expr.args.length === 1 &&
        expr.args[0].type === "identifier"
      ) {
        ordinary(expr.orderBy);
        ordinary(expr.partitionBy);
        add(alias, lookup(expr.args[0].name));
      } else {
        if (
          expr.type !== "literal" &&
          !(expr.type === "window" && expr.funcName.toUpperCase() === "ROW_NUMBER")
        )
          unsupported();
        ordinary(expr);
        add(alias, undefined);
      }
    }
    ordinary(node.where);
    ordinary(node.groupBy);
    ordinary(node.orderBy);
    return output;
  };
  const rewritten = structuredClone(statement);
  const columns = read(rewritten, new Map());
  if (!summed) unsupported();
  return { rewritten, columns };
}

export function decimalTotal(values: SqlPrimitive, scale: number) {
  if (!Array.isArray(values)) unsupported();
  let total: bigint | null = null;
  for (const value of values) {
    if (value === null) continue;
    if (typeof value !== "bigint") unsupported();
    total = (total ?? 0n) + value;
  }
  return total === null ? null : fixed(total, scale);
}
