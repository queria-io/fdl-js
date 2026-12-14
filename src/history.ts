// The history of versions, following https://fdl.queria.io/spec/versions: `parents` lists a
// version's parents, the first one being the branch it was made on
import {
  FdlError,
  type RecordEntry,
  type Version,
  readRecord,
  readVersion,
  resolve,
} from "./repo.js";
import type { Store } from "./store.js";

type Read = (id: string) => Promise<RecordEntry>;

/** Reads each version's record once */
const reader = (store: Store): Read => {
  const read = new Map<string, Promise<RecordEntry>>();
  return (id) => {
    const reading = read.get(id) ?? readRecord(store, id);
    read.set(id, reading);
    return reading;
  };
};

export type LogOptions = { limit?: number };

/**
 * The versions from the one rev names back to the first, by first parent, newest first, as
 * `fdl log` lists them. Expired versions are listed too, marked `expired`. To read on from the
 * last of a page, pass its first parent as rev
 */
export const log = async (
  store: Store,
  rev = "HEAD",
  { limit = Number.POSITIVE_INFINITY }: LogOptions = {},
): Promise<RecordEntry[]> => {
  if (!(limit >= 0) || (Number.isFinite(limit) && !Number.isInteger(limit)))
    throw new FdlError(`limit must be a non-negative integer: ${limit}`);
  const entries: RecordEntry[] = [];
  let id = limit > 0 ? await resolve(store, rev) : undefined;
  while (id !== undefined && entries.length < limit) {
    const entry = await readRecord(store, id);
    entries.push(entry);
    id = entry.record.parents[0];
  }
  return entries;
};

/** Whether `older` is `newer` or behind it by first parent. `seq` falls by one at each step */
const behindByFirstParent = async (read: Read, older: string, newer: string): Promise<boolean> => {
  const { seq } = (await read(older)).record;
  let current: string | undefined = newer;
  while (current !== undefined) {
    if (current === older) return true;
    const { record } = await read(current);
    if (record.seq <= seq) return false;
    current = record.parents[0];
  }
  return false;
};

/** `id` and every version behind it, through every parent */
const ancestors = async (read: Read, id: string): Promise<Map<string, RecordEntry>> => {
  const found = new Map<string, RecordEntry>();
  const pending = [id];
  for (let current = pending.pop(); current !== undefined; current = pending.pop()) {
    if (found.has(current)) continue;
    const entry = await read(current);
    found.set(current, entry);
    pending.push(...entry.record.parents.filter((parent) => !found.has(parent)));
  }
  return found;
};

export type AncestorOptions = {
  /** Follow first parents only, as the branch's own history does. By default every parent is followed */
  firstParent?: boolean;
};

/**
 * Whether the version `ancestor` names is the one `descendant` names or behind it. Through every
 * parent, breadth first, by default: `seq` is no bound there, since a merge's `seq` follows its
 * first parent. With `firstParent`, the walk stops once `seq` is below the ancestor's
 */
export const isAncestor = async (
  store: Store,
  ancestor: string,
  descendant: string,
  { firstParent = false }: AncestorOptions = {},
): Promise<boolean> => {
  const read = reader(store);
  const [older, newer] = await Promise.all([resolve(store, ancestor), resolve(store, descendant)]);
  if (firstParent) return behindByFirstParent(read, older, newer);
  const seen = new Set<string>();
  let level = [newer];
  while (level.length > 0) {
    if (level.includes(older)) return true;
    level.forEach((id) => seen.add(id));
    const parents = (await Promise.all(level.map(read))).flatMap((e) => e.record.parents);
    level = [...new Set(parents)].filter((id) => !seen.has(id));
  }
  return false;
};

/**
 * The common ancestors of two versions that no other common ancestor descends from, by ID, as
 * `fdl merge` finds them. When one is behind the other by first parent, it is the only base, and
 * only the versions between the two are read
 */
export const mergeBases = async (store: Store, a: string, b: string): Promise<string[]> => {
  const read = reader(store);
  const [ours, theirs] = await Promise.all([resolve(store, a), resolve(store, b)]);
  if (await behindByFirstParent(read, ours, theirs)) return [ours];
  if (await behindByFirstParent(read, theirs, ours)) return [theirs];
  const [mine, other] = await Promise.all([ancestors(read, ours), ancestors(read, theirs)]);
  const common = [...mine.keys()].filter((id) => other.has(id));
  const behind = new Set(common.flatMap((id) => mine.get(id)!.record.parents));
  return common.filter((id) => !behind.has(id)).sort();
};

/** A date and time with no offset, which FDL reads as UTC (Date.parse would read it as local time) */
const NO_OFFSET = /^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?)$/;

/** An ISO time in ms, or NaN. A time without an offset is UTC, and a date alone is its start in UTC */
const parseTime = (text: string): number => {
  const local = NO_OFFSET.exec(text);
  return Date.parse(local ? `${local[1]}T${local[2]}Z` : text);
};

const timeOf = (time: Date | string): number => {
  const ms = time instanceof Date ? time.getTime() : parseTime(time);
  if (Number.isNaN(ms)) throw new FdlError(`not a time: ${String(time)}`);
  return ms;
};

/**
 * The version rev's branch held at `time`: the newest version by first parent whose `created_at`
 * is not after it, or null when the branch had none yet, as
 * https://fdl.queria.io/spec/reading#a-version-as-of-a-time defines it. A time without an offset
 * is UTC. A version whose `created_at` is not a time throws rather than being passed over. The
 * versions after `time` are read one by one, so a time far back reads much of the history
 */
export const resolveAsOf = async (
  store: Store,
  time: Date | string,
  rev = "HEAD",
): Promise<string | null> => {
  const at = timeOf(time);
  let id: string | undefined = await resolve(store, rev);
  while (id !== undefined) {
    const { record } = await readRecord(store, id);
    const made = parseTime(record.created_at);
    if (Number.isNaN(made)) throw new FdlError(`version ${id} has no valid created_at`);
    if (made <= at) return id;
    id = record.parents[0];
  }
  return null;
};

/** Opens the version rev's branch held at `time` (resolveAsOf). An expired one throws ExpiredError */
export const openAsOf = async (
  store: Store,
  time: Date | string,
  rev = "HEAD",
): Promise<Version> => {
  const id = await resolveAsOf(store, time, rev);
  if (id === null) throw new FdlError(`${rev} had no version at ${String(time)}`);
  return readVersion(store, id);
};
