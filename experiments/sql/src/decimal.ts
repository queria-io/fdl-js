import { FdlError } from "../../../src/repo.js";

/** Parquet DECIMAL uses signed integers or big-endian two's complement bytes. */
export function unscaled(value: unknown): bigint {
  if (typeof value === "bigint") return value;
  if (typeof value === "number" && Number.isSafeInteger(value)) return BigInt(value);
  if (value instanceof Uint8Array && value.length > 0 && value.length <= 16) {
    let n = (value[0] ?? 0) >= 128 ? -1n : 0n;
    for (const byte of value) n = (n << 8n) | BigInt(byte);
    return n;
  }
  throw new FdlError("invalid Parquet decimal");
}

export function fixed(value: bigint, scale: number): string {
  if (!Number.isInteger(scale) || scale < 0 || scale > 38)
    throw new FdlError("invalid decimal scale");
  if (scale === 0) return value.toString();
  const digits = (value < 0n ? -value : value).toString().padStart(scale + 1, "0");
  return (value < 0n ? "-" : "") + digits.slice(0, -scale) + "." + digits.slice(-scale);
}
