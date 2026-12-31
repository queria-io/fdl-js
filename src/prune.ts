import type { ExprNode } from "squirreling";

/** The least and greatest value of a column in a file or a row group, where they are known */
export type Limits = { type: string; lower?: bigint | Uint8Array; upper?: bigint | Uint8Array };

const bytesOf = (bounds: unknown, id: number): Uint8Array | undefined => {
  const value = Array.isArray(bounds)
    ? bounds.find((pair) => typeof pair === "object" && pair !== null && pair.key === id)?.value
    : typeof bounds === "object" && bounds !== null
      ? Object.entries(bounds).find(([key]) => Number(key) === id)?.[1]
      : undefined;
  return value instanceof Uint8Array ? value : undefined;
};

/** Little-endian for int, long and timestamps, big-endian for decimals: both two's complement */
const integer = (bytes: Uint8Array, bigEndian: boolean): bigint => {
  const ordered = bigEndian ? Array.from(bytes) : Array.from(bytes).reverse();
  const magnitude = ordered.reduce((n, byte) => (n << 8n) | BigInt(byte), 0n);
  return bytes.length && ordered[0] >= 0x80
    ? magnitude - (1n << BigInt(bytes.length * 8))
    : magnitude;
};

const WIDTH: Record<string, number> = { int: 4, long: 8, timestamp: 8, timestamptz: 8 };

const numeric = (type: string) => type in WIDTH || type.startsWith("decimal(");

/** A bound of an Iceberg manifest: single-value bytes, by field ID */
const manifestBound = (bytes: Uint8Array | undefined, type: string) =>
  !bytes || type === "string"
    ? bytes
    : type.startsWith("decimal(")
      ? bytes.length
        ? integer(bytes, true)
        : undefined
      : bytes.length === WIDTH[type]
        ? integer(bytes, false)
        : undefined;

export const manifestLimits = (
  column: { id: number; type: string },
  lower: unknown,
  upper: unknown,
): Limits => {
  const type = column.type.replaceAll(" ", "");
  return {
    type,
    lower: manifestBound(bytesOf(lower, column.id), type),
    upper: manifestBound(bytesOf(upper, column.id), type),
  };
};

const whole = (value: unknown): bigint | undefined =>
  typeof value === "bigint"
    ? value
    : typeof value === "number" && Number.isSafeInteger(value)
      ? BigInt(value)
      : undefined;

/** UTF-8 byte order, the order of the bounds. A truncated bound is still a bound */
const order = (a: Uint8Array, b: Uint8Array): number => {
  const at = a.findIndex((byte, i) => byte !== b[i]);
  return at < 0 || at >= b.length ? a.length - b.length : a[at] - b[at];
};

const text = new TextEncoder();

/**
 * A statistic of a Parquet row group, as hyparquet reads it with timestamps kept in microseconds.
 * A decimal arrives as a rounded number, so it gives no limit
 */
const statistic = (value: unknown, type: string) =>
  type === "string"
    ? typeof value === "string"
      ? text.encode(value)
      : undefined
    : type in WIDTH
      ? whole(value)
      : undefined;

export const statisticLimits = (type: string, lower: unknown, upper: unknown): Limits => {
  const plain = type.replaceAll(" ", "");
  return { type: plain, lower: statistic(lower, plain), upper: statistic(upper, plain) };
};

/** Whether rows within these limits can include one where the column `op` the value */
const possible = ({ type, lower, upper }: Limits, op: string, value: unknown): boolean => {
  if (type === "string") {
    if ((op !== "=" && op !== "==") || typeof value !== "string") return true;
    const bytes = text.encode(value);
    return (
      !(lower instanceof Uint8Array && order(bytes, lower) < 0) &&
      !(upper instanceof Uint8Array && order(bytes, upper) > 0)
    );
  }
  // A decimal or a timestamp is compared as the integer the exact path rewrote the literal to
  const unit = type === "int" || type === "long" || typeof value === "bigint";
  const wanted = numeric(type) && unit ? whole(value) : undefined;
  if (wanted === undefined) return true;
  const low = typeof lower === "bigint" ? lower : undefined;
  const high = typeof upper === "bigint" ? upper : undefined;
  switch (op) {
    case "=":
    case "==":
      return !(low !== undefined && wanted < low) && !(high !== undefined && wanted > high);
    case "<":
      return low === undefined || low < wanted;
    case "<=":
      return low === undefined || low <= wanted;
    case ">":
      return high === undefined || high > wanted;
    case ">=":
      return high === undefined || high >= wanted;
    default:
      return true;
  }
};

const FLIPPED: Record<string, string> = { "<": ">", "<=": ">=", ">": "<", ">=": "<=" };

/**
 * Whether a file or a row group can hold a row that passes the scan's predicate. Looks only at the
 * conditions joined by AND that compare a column with a literal. Anything else keeps the rows, as
 * does a column without limits.
 */
export const mayMatch = (
  where: ExprNode | undefined,
  limits: (column: string) => Limits | undefined,
): boolean => {
  if (!where) return true;
  if (where.type === "binary" && where.op === "AND")
    return mayMatch(where.left, limits) && mayMatch(where.right, limits);
  if (where.type === "binary") {
    const { left, right, op } = where;
    const forward = left.type === "identifier" && right.type === "literal";
    const column = forward ? left : right;
    const literal = forward ? right : left;
    if (column.type !== "identifier" || literal.type !== "literal" || column.prefix) return true;
    const found = limits(column.name);
    return !found || possible(found, forward ? op : (FLIPPED[op] ?? op), literal.value);
  }
  if (where.type === "in valuelist" && where.expr.type === "identifier" && !where.expr.prefix) {
    const found = limits(where.expr.name);
    return (
      !found ||
      where.values.some((value) => value.type !== "literal" || possible(found, "=", value.value))
    );
  }
  return true;
};
