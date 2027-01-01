import { qualifiedTableEdits } from "./qualified-tables.js";
import {
  tokenizeSql,
  asyncRow,
  type Statement,
  type QueryResults,
  type SqlPrimitive,
} from "squirreling";
import { decimalSumPlan, decimalTotal } from "./decimal-sum.js";
import { fixed } from "./decimal.js";
import { FdlError } from "./repo.js";
import type { Metadata } from "./catalog.js";

type FieldType = Metadata["schemas"][number]["fields"][number]["type"];

function lossy(type: FieldType): boolean {
  if (typeof type === "string") return /^(decimal\b|timestamp)/i.test(type);
  if (type.type === "struct") return type.fields.some((f) => lossy(f.type));
  if (type.type === "list") return lossy(type.element);
  return lossy(type.key) || lossy(type.value);
}

type Node = Record<string, unknown>;
/** How an exact column's integers read: a decimal's scale, or a timestamp */
type Exact = { scale: number } | "timestamp";
type Edit = { start: number; end: number; text: string };

const isNode = (v: unknown): v is Node => typeof v === "object" && v !== null && !Array.isArray(v);
const COMPARE = new Set(["=", "==", "<>", "!=", "<", "<=", ">", ">="]);
const DECIMAL = /^decimal\((\d+),(\d+)\)$/;
const NUMBER = /^(-?)(\d+)(?:\.(\d+))?$/;
const INSTANT =
  /^(\d{4})-(\d\d)-(\d\d)(?:[ T](\d\d):(\d\d)(?::(\d\d)(?:\.(\d{1,6}))?)?)?\s*(?:(Z)|([+-])(\d\d)(?::?(\d\d))?)?$/i;

const exactOf = (type: string): Exact | undefined => {
  const scale = DECIMAL.exec(type.replaceAll(" ", ""))?.[2];
  if (scale !== undefined && Number(scale) > 38) throw new FdlError("Invalid decimal precision");
  return scale !== undefined
    ? { scale: Number(scale) }
    : type === "timestamp" || type === "timestamptz"
      ? "timestamp"
      : undefined;
};

const same = (a: Exact, b: Exact) =>
  a === b || (a !== "timestamp" && b !== "timestamp" && a.scale === b.scale);

/** A decimal number as written, as the unscaled integer of a column's scale */
const unscaled = (text: string, scale: number): bigint => {
  const [, sign, whole, fraction = ""] = NUMBER.exec(text.trim()) ?? [];
  if (whole === undefined) throw new FdlError(`not a decimal number: ${text}`);
  if (/[1-9]/.test(fraction.slice(scale)))
    throw new FdlError(`${text} has more decimal places than the column (${scale})`);
  return BigInt(`${sign}${whole}${fraction.slice(0, scale).padEnd(scale, "0")}`);
};

/** A timestamp as written (UTC without an offset) as microseconds since 1970 */
const micros = (text: string): bigint => {
  const [, y, mo, d, h = "0", mi = "0", s = "0", f = "", , sign, oh = "0", om = "0"] =
    INSTANT.exec(text.trim()) ?? [];
  if (y === undefined) throw new FdlError(`not a timestamp: ${text}`);
  const date = new Date(0);
  date.setUTCFullYear(Number(y), Number(mo) - 1, Number(d));
  const ms = date.setUTCHours(Number(h), Number(mi), Number(s));
  if (
    date.getUTCFullYear() !== Number(y) ||
    date.getUTCMonth() !== Number(mo) - 1 ||
    date.getUTCDate() !== Number(d) ||
    Number(oh) > 23 ||
    Number(om) > 59
  )
    throw new FdlError("invalid timestamp: " + text);
  const offset = (sign === "-" ? -1 : 1) * (Number(oh) * 60 + Number(om)) * 60_000;
  return BigInt(ms - offset) * 1000n + BigInt(f.padEnd(6, "0") || "0");
};

/**
 * The literals compared with exact columns, as edits of the query's text. Throws on a use of an
 * exact column that would give a wrong answer: arithmetic, functions and sums
 */
const edits = (sql: string, root: unknown, exact: (name: string) => Exact | undefined) => {
  const out: Edit[] = [];
  const named = new Map<string, Exact>();
  const column = (v: unknown): Exact | undefined =>
    isNode(v) && v["type"] === "identifier" ? exact(String(v["name"])) : undefined;
  // An alias may be visible in HAVING or another expression. Do not let
  // unscaled integers escape into arithmetic or unconverted comparisons.
  const aliases = new Set<string>();
  if (isNode(root) && Array.isArray(root.columns)) {
    for (const item of root.columns) {
      if (!isNode(item) || typeof item.alias !== "string" || !column(item.expr)) continue;
      aliases.add(item.alias.toLowerCase());
    }
  }
  const span = (node: Node) => ({
    start: Number(node["positionStart"]),
    end: Number(node["positionEnd"]),
  });
  const literal = (node: unknown, kind: Exact): void => {
    if (
      isNode(node) &&
      node.type === "cast" &&
      (node.toType !== "TIMESTAMP" || kind !== "timestamp")
    )
      throw new FdlError("unsafe literal cast");
    const cast = isNode(node) && node["type"] === "cast" ? node["expr"] : node;
    if (!isNode(node) || !isNode(cast) || cast["type"] !== "literal")
      throw new FdlError(
        "a decimal or timestamp column keeps its precision only against a literal or a column of its type",
      );
    const { start, end } = span(cast);
    const raw = typeof cast["value"] === "string" ? cast["value"] : sql.slice(start, end);
    const value = kind === "timestamp" ? micros(raw) : unscaled(raw, kind.scale);
    out.push({ ...span(node), text: `${value}n` });
  };
  const visit = (v: unknown): void => {
    if (Array.isArray(v)) return v.forEach(visit);
    if (!isNode(v)) return;
    const type = v["type"];
    if (type === "cast" && /^(TIMESTAMP|DECIMAL)/i.test(String(v.toType)))
      throw new FdlError("cast may lose precision");
    if (type === "identifier") {
      if (exact(String(v["name"])) || aliases.has(String(v.name).toLowerCase()))
        throw new FdlError(
          `${String(v["name"])} requires exact precision: only comparisons, IS NULL, GROUP BY and ORDER BY are exact`,
        );
      return;
    }
    const shown = type === "derived" ? column(v["expr"]) : undefined;
    if (shown && isNode(v["expr"])) {
      named.set(String(v["alias"] ?? v["expr"]["name"]), shown);
      return;
    }
    if (type === "binary" && COMPARE.has(String(v["op"]))) {
      const [left, right] = [column(v["left"]), column(v["right"])];
      if (left && right) {
        if (!same(left, right)) throw new FdlError("the columns compared differ in type");
        return;
      }
      if (left) return literal(v["right"], left);
      if (right) return literal(v["left"], right);
    }
    const listed = type === "in valuelist" ? column(v["expr"]) : undefined;
    if (listed && Array.isArray(v["values"]))
      return v["values"].forEach((value) => literal(value, listed));
    if (type === "unary" && /^IS( NOT)? NULL$/.test(String(v["op"])) && column(v["argument"]))
      return;
    for (const [key, child] of Object.entries(v)) {
      if (key === "groupBy" && Array.isArray(child)) visit(child.filter((g) => !column(g)));
      else if (key === "orderBy" && Array.isArray(child))
        visit(
          child.filter(
            (o) =>
              !(
                isNode(o) &&
                (column(o.expr) ||
                  (isNode(o.expr) &&
                    o.expr.type === "identifier" &&
                    aliases.has(String(o.expr.name).toLowerCase())))
              ),
          ),
        );
      else visit(child);
    }
  };
  visit(root);
  return { edits: out, named };
};

const apply = (sql: string, list: Edit[]) =>
  [...list]
    .sort((a, b) => b.start - a.start)
    .reduce((text, { start, end, text: to }) => text.slice(0, start) + to + text.slice(end), sql);

/** timestamptz '...' is not in squirreling's grammar. The integer is the same as for timestamp */
export const withoutZone = (sql: string) => {
  const tokens = tokenizeSql(sql);
  return apply(sql, [
    ...qualifiedTableEdits(tokens),
    ...tokens.flatMap((t, i) =>
      t.type === "identifier" &&
      t.value.toLowerCase() === "timestamptz" &&
      tokens[i + 1]?.type === "string"
        ? [{ start: t.positionStart, end: t.positionEnd, text: "timestamp" }]
        : [],
    ),
  ]);
};

const selects = (v: unknown): number =>
  Array.isArray(v)
    ? v.reduce<number>((n, child) => n + selects(child), 0)
    : isNode(v)
      ? Object.values(v).reduce<number>((n, child) => n + selects(child), 0) +
        (v["type"] === "select" ? 1 : 0)
      : 0;

const joined = (statement: Node) => Array.isArray(statement.joins) && statement.joins.length > 0;
const usesUsing = (statement: Node) =>
  Array.isArray(statement.joins) &&
  statement.joins.some((join) => isNode(join) && Array.isArray(join.using) && join.using.length);

// Examine the parsed query before pruning, expression evaluation or aggregation.
// Include operands in JOIN USING, subqueries, CTEs, windows and sort expressions.
// Conservative across table aliases: ambiguous names are blocked, too.
export function precisionPlan(sql: string, statement: Statement, tables: Metadata[]) {
  const names = new Set<string>();
  let star = false;
  function visit(node: unknown) {
    if (!node || typeof node !== "object") return;
    if ("type" in node) {
      if (node.type === "identifier" && "name" in node && typeof node.name === "string")
        names.add(node.name.toLowerCase());
      if (node.type === "star") star = true;
    }
    if ("using" in node && Array.isArray(node.using))
      for (const name of node.using) names.add(String(name).toLowerCase());
    for (const [key, child] of Object.entries(node)) {
      if (
        key === "args" &&
        "funcName" in node &&
        typeof node.funcName === "string" &&
        node.funcName.toLowerCase() === "count" &&
        Array.isArray(child) &&
        child.length === 1 &&
        child[0]?.type === "star"
      )
        continue;
      visit(child);
    }
  }
  // A column that the outermost SELECT only lists is not compared, grouped or sorted. A timestamp
  // read that way is the same Date on either path, so it does not need the exact one.
  const listed = new Map<string, string>();
  const plain =
    isNode(statement) && statement.type === "select" && !statement.distinct ? statement : undefined;
  const items = plain && Array.isArray(plain.columns) ? plain.columns : [];
  const only = (item: unknown) =>
    isNode(item) && item.type === "derived" && isNode(item.expr) && item.expr.type === "identifier"
      ? { name: String(item.expr.name).toLowerCase(), alias: item.alias }
      : undefined;
  for (const item of items) {
    const shown = only(item);
    if (shown) listed.set(shown.name, String(shown.alias ?? shown.name).toLowerCase());
    else visit(item);
  }
  if (plain) {
    for (const [key, child] of Object.entries(plain)) if (key !== "columns") visit(child);
  } else visit(statement);
  const compared = (name: string) => {
    const alias = listed.get(name);
    return names.has(name) || (alias !== undefined && alias !== name && names.has(alias));
  };

  const fields = tables.map((metadata) => {
    const schema = metadata.schemas.find((s) => s["schema-id"] === metadata["current-schema-id"]);
    if (!schema) throw new FdlError("Missing current schema");
    return new Set(schema.fields.map((f) => f.name.toLowerCase()));
  });
  const holders = (key: string) => fields.filter((names) => names.has(key)).length;
  const kinds = new Map<string, Exact>();
  for (const metadata of tables) {
    const schema = metadata.schemas.find((s) => s["schema-id"] === metadata["current-schema-id"]);
    if (!schema) throw new FdlError("Missing current schema");
    for (const field of schema.fields) {
      const key = field.name.toLowerCase();
      if (!(star || names.has(key) || listed.has(key)) || !lossy(field.type)) continue;
      const kind = typeof field.type === "string" ? exactOf(field.type) : undefined;
      if (!kind) throw new FdlError("Unsupported precision for " + field.name);
      // Columns are known by name alone, so a name must mean one column across the joined tables
      if (holders(key) > 1)
        throw new FdlError(field.name + " requires exact precision and is in more than one table");
      kinds.set(key, kind);
    }
  }
  // The exact path reads every timestamp as an integer, so it is all or nothing
  if ([...kinds].every(([key, kind]) => kind === "timestamp" && !compared(key))) kinds.clear();
  const exact = (name: string) => kinds.get(name.toLowerCase());
  const sums =
    kinds.size &&
    tables.length === 1 &&
    (statement.type === "with" ||
      (statement.type === "select" &&
        !statement.joins.length &&
        (selects(statement) > 1 ||
          statement.columns.some(
            (c) =>
              c.type === "derived" &&
              c.alias &&
              c.expr.type === "function" &&
              c.expr.funcName.toUpperCase() === "SUM" &&
              c.expr.args[0]?.type === "identifier" &&
              exact(c.expr.args[0].name),
          ))))
      ? decimalSumPlan(statement, fields[0], exact)
      : undefined;
  if (
    !sums &&
    kinds.size &&
    (!isNode(statement) ||
      statement.type !== "select" ||
      selects(statement) !== 1 ||
      (joined(statement) && (star || usesUsing(statement))))
  )
    throw new FdlError(
      "Exact precision requires a single SELECT, and a join that names its columns and joins ON",
    );
  const { edits: list, named } = sums
    ? { edits: [], named: sums.columns }
    : edits(sql, statement, exact);
  const show = (name: string) =>
    sums
      ? sums.columns.get(name.toLowerCase())
      : (named.get(name) ?? (star ? exact(name) : undefined));
  return {
    exact: kinds.size > 0,
    rewritten: sums?.rewritten ?? (list.length ? apply(sql, list) : undefined),
    project(result: QueryResults): QueryResults {
      if (!result.columns.some(show)) return result;
      const { columns, signal } = result;
      return {
        columns,
        signal,
        async *rows() {
          for await (const row of result.rows()) {
            const values: Record<string, SqlPrimitive> = {};
            for (const name of columns) {
              const kind = show(name);
              const value = row.resolved ? row.resolved[name] : await row.cells[name]();
              if (!kind || value == null) values[name] = value;
              else if (kind !== "timestamp" && "total" in kind && kind.total)
                values[name] = decimalTotal(value, kind.scale);
              else if (typeof value !== "bigint") throw new FdlError("Lost precision in " + name);
              else if (kind === "timestamp") {
                const date = new Date(
                  Number((value - (((value % 1000n) + 1000n) % 1000n)) / 1000n),
                );
                if (!Number.isFinite(date.getTime()))
                  throw new FdlError("timestamp outside Date range");
                values[name] = date;
              } else values[name] = fixed(value, kind.scale);
            }
            yield asyncRow(values, columns);
          }
        },
      };
    },
  };
}
