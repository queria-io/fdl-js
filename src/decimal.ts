import { type FileMetaData, parquetSchema, type SchemaElement, type SchemaTree } from "hyparquet";
import { isListLike, isMapLike } from "hyparquet/src/schema.js";
import { FdlError } from "./repo.js";

export const decimal = (s: SchemaElement) =>
  s.converted_type === "DECIMAL" || s.logical_type?.type === "DECIMAL";

// Parquet stores the unscaled integer as INT32, INT64 or big-endian two's complement.
const unscaled = (value: unknown): bigint => {
  if (typeof value === "bigint") return value;
  if (typeof value === "number" && Number.isSafeInteger(value)) return BigInt(value);
  if (value instanceof Uint8Array && value.length > 0 && value.length <= 16) {
    let n = (value[0] ?? 0) >= 128 ? -1n : 0n;
    for (const byte of value) n = (n << 8n) | BigInt(byte);
    return n;
  }
  throw new FdlError("invalid Parquet decimal");
};

const fixed = (value: unknown, scale: number): string => {
  const n = unscaled(value);
  if (scale === 0) return n.toString();
  const digits = (n < 0n ? -n : n).toString().padStart(scale + 1, "0");
  return (n < 0n ? "-" : "") + digits.slice(0, -scale) + "." + digits.slice(-scale);
};

type Convert = (value: unknown) => unknown;

// Use the physical schema, before fields are renamed or added by the manifest.
const converter = (node: SchemaTree): Convert | undefined => {
  const { element, children } = node;
  if (decimal(element)) {
    const scale =
      element.logical_type?.type === "DECIMAL" ? element.logical_type.scale : (element.scale ?? 0);
    // Iceberg decimals have at most 38 digits. Never pad to an arbitrary footer-supplied size.
    if (!Number.isInteger(scale) || scale < 0 || scale > 38)
      throw new FdlError("invalid decimal scale");
    return (value) => (value == null ? value : fixed(value, scale));
  }
  const group = children[0];
  if (group && isListLike(node)) {
    const convert = converter(group.children[0] ?? group);
    return convert && ((value) => (Array.isArray(value) ? value.map(convert) : value));
  }
  if (group && isMapLike(node)) {
    const [key, item] = group.children;
    const convertKey = key && converter(key);
    const convertValue = item && converter(item);
    if (!convertKey && !convertValue) return;
    // hyparquet has already turned the physical map keys into object property names.
    const name = (k: string) => {
      if (!convertKey) return k;
      const bytes =
        key?.element.type === "BYTE_ARRAY" || key?.element.type === "FIXED_LEN_BYTE_ARRAY";
      return String(convertKey(bytes ? Uint8Array.from(k.split(",").map(Number)) : BigInt(k)));
    };
    return (value) =>
      value && typeof value === "object"
        ? Object.fromEntries(
            Object.entries(value).map(([k, v]) => [name(k), convertValue ? convertValue(v) : v]),
          )
        : value;
  }
  const fields = children.flatMap((child) => {
    const convert = converter(child);
    return convert ? [{ name: child.element.name, convert }] : [];
  });
  if (fields.length === 0) return;
  return (value) => {
    if (value && typeof value === "object") {
      for (const { name, convert } of fields) {
        if (Object.hasOwn(value, name)) Reflect.set(value, name, convert(Reflect.get(value, name)));
      }
    }
    return value;
  };
};

/** Read physical values instead of rounding to number. Leave the shared footer unchanged. */
export function exactDecimals(metadata: FileMetaData) {
  if (!metadata.schema.some(decimal)) return;
  const convert = converter(parquetSchema(metadata));
  const schema = metadata.schema.map((s) => {
    if (decimal(s)) return { ...s, converted_type: undefined, logical_type: undefined };
    // utf8 is disabled for byte-array decimals. Keep hyparquet's default for plain byte arrays.
    if (s.type === "BYTE_ARRAY" && !s.converted_type && !s.logical_type)
      return { ...s, converted_type: "UTF8" as const };
    return s;
  });
  return { metadata: { ...metadata, schema }, convert };
}

/** Normalize fixed-point literals to a common Iceberg scale for numeric comparison. */
export const decimalKey = (value: unknown): bigint => {
  if (typeof value !== "string" || !/^[+-]?\d{1,38}(?:\.\d{1,38})?$/.test(value))
    throw new FdlError("expected an exact decimal string");
  const [integer, fraction = ""] = value.split(".");
  return BigInt(integer + fraction.padEnd(38, "0"));
};
