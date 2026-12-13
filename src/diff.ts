// What changed between two versions, following https://fdl.queria.io/spec/versions#diff and
// fdl-cli's `fdl diff`: a version's own `diff` against its first parent, otherwise a comparison of
// the two versions' tables.json
import { type FileList, type VersionRecord, readRecord, readVersion, resolve } from "./repo.js";
import type { Store } from "./store.js";

/** One column difference in a table both versions hold. `column` is the name in the new version */
export type ColumnChange = {
  table: string;
  /** "add_column", "drop_column", "rename_column", "change_type", or a kind a later writer adds */
  kind: string;
  column: string;
  /** Whether SQL written for the old version may fail on the new one */
  breaking: boolean;
  /** rename_column: the old name */
  from?: string;
  /** change_type: DuckLake's type names */
  from_type?: string;
  to_type?: string;
};

export type VersionDiff = {
  /** The tables only one of the two holds, by `schema.table` */
  tables: { added: string[]; dropped: string[] };
  /** The tables both hold whose row count differs */
  rows: { table: string; from: number; to: number }[];
  columns: ColumnChange[];
  /** The tables both hold whose data files differ, even with the same rows */
  data: string[];
  /** The tables and views both hold whose declarations (primary_key, assets, profile) differ */
  declarations?: string[];
  /** The dependencies only one holds, or whose url or version differs */
  dependencies?: string[];
};

const strings = (value: unknown): string[] =>
  Array.isArray(value) ? value.filter((v): v is string => typeof v === "string") : [];

const objects = (value: unknown): Record<string, unknown>[] =>
  Array.isArray(value)
    ? value.filter((v): v is Record<string, unknown> => typeof v === "object" && v !== null)
    : [];

/**
 * A version's own `diff`: what changed since its first parent, or in the first version. Undefined
 * when the writer left it out. Keys a reader does not know are left out; column changes of a kind
 * it does not know are kept, with their `breaking`
 */
export const recordedDiff = (record: VersionRecord): VersionDiff | undefined => {
  const diff = record.diff as Record<string, unknown> | undefined;
  if (typeof diff !== "object" || diff === null) return undefined;
  const tables = (diff.tables ?? {}) as Record<string, unknown>;
  return {
    tables: { added: strings(tables.added), dropped: strings(tables.dropped) },
    rows: objects(diff.rows) as VersionDiff["rows"],
    columns: objects(diff.columns) as ColumnChange[],
    data: strings(diff.data),
    ...("declarations" in diff ? { declarations: strings(diff.declarations) } : {}),
    ...("dependencies" in diff ? { dependencies: strings(diff.dependencies) } : {}),
  };
};

/** The type changes every value of the old type fits, which SQL written for it survives */
const WIDENINGS = new Set(
  [
    "int8:int16 int8:int32 int8:int64 int16:int32 int16:int64 int32:int64",
    "uint8:uint16 uint8:uint32 uint8:uint64 uint8:int16 uint8:int32 uint8:int64",
    "uint16:uint32 uint16:uint64 uint16:int32 uint16:int64 uint32:uint64 uint32:int64",
    "float32:float64",
  ].flatMap((line) => line.split(" ")),
);

type Table = FileList["tables"][string];

const liveRows = (table: Table) =>
  table.files.reduce((sum, f) => sum + f.rows - (f.deletes?.rows ?? 0), 0);

const fileSet = (table: Table) =>
  [...new Set(table.files.flatMap((f) => (f.deletes ? [f.path, f.deletes.path] : [f.path])))]
    .sort()
    .join("\n");

const typesOf = (table: Table) => new Map(table.columns.map((c) => [c.name, c.type]));

/** Column changes found by name: a rename shows as a drop and an add */
const columnChanges = (table: string, old: Table, now: Table): ColumnChange[] => {
  const [before, after] = [typesOf(old), typesOf(now)];
  return [
    ...[...after.keys()]
      .filter((c) => !before.has(c))
      .map((column) => ({ table, kind: "add_column", column, breaking: false })),
    ...[...before.keys()]
      .filter((c) => !after.has(c))
      .map((column) => ({ table, kind: "drop_column", column, breaking: true })),
    ...[...after]
      .filter(([c, type]) => before.has(c) && before.get(c) !== type)
      .map(([column, to_type]) => {
        const from_type = before.get(column)!;
        const breaking = !WIDENINGS.has(`${from_type}:${to_type}`);
        return { table, kind: "change_type", column, from_type, to_type, breaking };
      }),
  ];
};

const names = (value: unknown): string[] | undefined => {
  const list = strings(value);
  return Array.isArray(value) && list.length > 0 && list.length === value.length ? list : undefined;
};

/** What a tables.json declares of one table or view, as text to compare */
const declared = (files: FileList, name: string): string => {
  const entry = (files.tables[name] ?? files.views?.[name]) as Record<string, unknown> | undefined;
  return JSON.stringify([
    names(entry?.primary_key),
    names(entry?.assets),
    entry?.profile === false,
  ]);
};

const dependencyOf = (files: FileList, name: string): string | undefined => {
  const dep = files.dependencies?.[name] as Record<string, unknown> | undefined;
  if (typeof dep?.url !== "string") return undefined;
  return JSON.stringify([dep.url, typeof dep.version === "string" ? dep.version : null]);
};

const EMPTY: FileList = { tables: {} };

/**
 * The differences from `old` to `now`, from their tables.json, as `fdl diff` finds them between
 * two versions. `old` is null before the first version. Columns are compared by name, so a rename
 * shows as a drop and an add; a version's own `diff` knows renames
 */
export const diffVersions = (old: FileList | null, now: FileList): VersionDiff => {
  const before = old ?? EMPTY;
  const kept = Object.keys(now.tables)
    .filter((name) => name in before.tables)
    .sort();
  const both = (files: FileList) => [
    ...Object.keys(files.tables),
    ...Object.keys(files.views ?? {}),
  ];
  const viewed = new Set(both(before));
  const depNames = new Set([
    ...Object.keys(before.dependencies ?? {}),
    ...Object.keys(now.dependencies ?? {}),
  ]);
  return {
    tables: {
      added: Object.keys(now.tables)
        .filter((n) => !(n in before.tables))
        .sort(),
      dropped: Object.keys(before.tables)
        .filter((n) => !(n in now.tables))
        .sort(),
    },
    rows: kept
      .map((table) => ({
        table,
        from: liveRows(before.tables[table]!),
        to: liveRows(now.tables[table]!),
      }))
      .filter((r) => r.from !== r.to),
    columns: kept.flatMap((t) => columnChanges(t, before.tables[t]!, now.tables[t]!)),
    data: kept.filter((t) => fileSet(before.tables[t]!) !== fileSet(now.tables[t]!)),
    declarations: [...new Set(both(now))]
      .filter((n) => viewed.has(n) && declared(before, n) !== declared(now, n))
      .sort(),
    dependencies: [...depNames]
      .filter((n) => dependencyOf(before, n) !== dependencyOf(now, n))
      .sort(),
  };
};

/**
 * What changed from the version `against` names to the one `rev` names, as `fdl diff` shows it.
 * `against` is the first parent when left out, and null for before the first version. Against the
 * first parent, the version's own `diff` is read from version.json alone, so it answers for an
 * expired version too; otherwise both versions' tables.json are compared, and an expired one
 * throws ExpiredError
 */
export const readDiff = async (
  store: Store,
  rev = "HEAD",
  against?: string | null,
): Promise<VersionDiff> => {
  const id = await resolve(store, rev);
  const { record } = await readRecord(store, id);
  const parent = record.parents[0] ?? null;
  const base =
    against === undefined ? parent : against === null ? null : await resolve(store, against);
  const recorded = base === parent ? recordedDiff(record) : undefined;
  if (recorded) return recorded;
  const [old, now] = await Promise.all([
    base === null ? null : readVersion(store, base),
    readVersion(store, id),
  ]);
  return diffVersions(old?.files ?? null, now.files);
};
