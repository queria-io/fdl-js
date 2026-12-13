// A table's profile, following https://fdl.queria.io/spec/versions#profiles: what each column
// holds, measured from the data, in one small file per table or view
import { ExpiredError, FdlError, resolve } from "./repo.js";
import type { Store } from "./store.js";

export type ProfileColumn = {
  name: string;
  /** DuckLake's type name; DuckDB's for a view */
  type: string;
  null_count?: number;
  distinct_count?: number;
  /** Each value as text with its row count, most common first: all of them when the length is distinct_count */
  values?: { value: string; count: number }[];
  min?: number | string;
  max?: number | string;
  mean?: number;
  std?: number;
  q1?: number;
  median?: number;
  q3?: number;
  histogram?: { start: number; end: number; count: number }[];
  span_days?: number;
  true_count?: number;
  false_count?: number;
  [k: string]: unknown;
};

/** A writer may leave out any key it cannot compute, and later ones may add keys */
export type Profile = {
  rows?: number;
  columns?: ProfileColumn[];
  /** The first rows, as JSON objects */
  head?: Record<string, unknown>[];
  geometry?: {
    column: string;
    count?: number;
    bbox?: [number, number, number, number];
    types?: string[];
    sample?: { type: "FeatureCollection"; features: unknown[] };
  };
  [k: string]: unknown;
};

const part = (name: string) => name !== "" && name !== "." && name !== ".." && !name.includes("/");

/**
 * The profile's key under the version, for a table or view `schema.table`, split at the first ".".
 * Null for a name a path cannot hold, which has no profile
 */
export const profileKey = (id: string, table: string): string | null => {
  const dot = table.indexOf(".");
  const [schema, name] = [table.slice(0, dot), table.slice(dot + 1)];
  return dot > 0 && part(schema) && part(name)
    ? `versions/${id}/profiles/${schema}/${name}.json`
    : null;
};

/**
 * The profile of a table or view (`schema.table`) in the version rev names, or null when it has
 * none: profiles are optional, so a reader must work without one. A version past retention has
 * lost its profiles, and throws ExpiredError
 */
export const readProfile = async (
  store: Store,
  rev: string,
  table: string,
): Promise<Profile | null> => {
  const id = await resolve(store, rev);
  const key = profileKey(id, table);
  const [text, expired] = await Promise.all([
    key === null ? null : store.text(key),
    store.text(`versions/${id}/expired.json`),
  ]);
  if (expired !== null) throw new ExpiredError(`version ${id} is past retention or withdrawn`);
  if (text === null) return null;
  const profile = JSON.parse(text) as unknown;
  if (typeof profile !== "object" || profile === null || Array.isArray(profile))
    throw new FdlError(`${key} is not a profile`);
  return profile as Profile;
};
