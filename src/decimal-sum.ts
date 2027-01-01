import type { Statement, WithStatement, SelectStatement } from "squirreling";
import { streamSum, unsupported } from "./stream-sum.js";

// A projected total still carries its scale, even through an alias or LAG.
type Value = { scale: number; total: boolean } | "timestamp" | undefined;
type Scope = Map<string, Value>;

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
  let stage: SelectStatement | undefined;
  let prior: WithStatement["ctes"] = [];
  const reserved = new Set<string>();
  const read = (
    node: Statement,
    scopes: Map<string, Scope>,
    visible: WithStatement["ctes"],
  ): Scope => {
    if (node.type === "with") {
      const local = new Map(scopes);
      const priorCtes = [...visible];
      for (const cte of node.ctes) {
        const name = cte.name.toLowerCase();
        if (local.has(name)) unsupported();
        reserved.add(name);
        local.set(name, read(cte.query, local, priorCtes));
        priorCtes.push(cte);
      }
      return read(node.query, local, priorCtes);
    }
    if (node.type !== "select" || !node.from || node.joins.length || node.distinct || node.having)
      unsupported();
    if (node.from.type === "table") reserved.add(node.from.table.toLowerCase());
    const input =
      node.from.type === "table"
        ? (scopes.get(node.from.table.toLowerCase()) ?? base)
        : node.from.type === "subquery"
          ? read(node.from.query, scopes, visible)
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
        if (stage && stage !== node) unsupported();
        stage = node;
        prior = [...visible];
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
    if (node.groupBy.length && stage !== node) unsupported();
    ordinary(node.where);
    for (const key of node.groupBy) {
      if (key.type !== "identifier" || lookup(key.name)) unsupported();
      if (
        key.prefix &&
        key.prefix !==
          (node.from.alias ?? (node.from.type === "table" ? node.from.table : undefined))
      )
        unsupported();
    }
    ordinary(node.orderBy);
    return output;
  };
  const rewritten = structuredClone(statement);
  const columns = read(rewritten, new Map(), []);
  if (!stage) unsupported();
  let relation = "__fdl_totals";
  while (reserved.has(relation)) relation += "_";
  return { rewritten, columns, relation, source: streamSum(stage, prior, relation) };
}
