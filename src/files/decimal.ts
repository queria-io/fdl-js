import { type FileMetaData, parquetSchema, type SchemaElement, type SchemaTree } from "hyparquet";
import { isListLike, isMapLike } from "hyparquet/src/schema.js";
import { fixed, unscaled } from "../decimal.js";

const decimal = (s: SchemaElement) =>
  s.converted_type === "DECIMAL" || s.logical_type?.type === "DECIMAL";

type Convert = (value: unknown) => unknown;

// Use the physical schema, before fields are renamed or added by the manifest.
const converter = (node: SchemaTree): Convert | undefined => {
  const { element, children } = node;
  if (decimal(element)) {
    const scale =
      element.logical_type?.type === "DECIMAL" ? element.logical_type.scale : (element.scale ?? 0);
    return (value) => (value == null ? value : fixed(unscaled(value), scale));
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
export function exactDecimals(
  metadata: FileMetaData,
): { metadata: FileMetaData; convert: Convert | undefined } | undefined {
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
