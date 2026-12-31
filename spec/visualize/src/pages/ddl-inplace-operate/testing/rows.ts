export type Version = { value: number; by: number };
/** The rows that are not deleted, by their ids. */
export type Rows = ReadonlyMap<number, Version>;

export const hasTwice = (values: readonly (string | number)[]): boolean => new Set(values).size < values.length;
export const hasValueTwice = (rows: Rows): boolean => hasTwice([...rows.values()].map(({ value }) => value));

/** The rows with a new version of one of them, or without it. */
export function changed(rows: Rows, key: number, now: Version | undefined): Rows {
  const all = new Map(rows);
  if (now === undefined) all.delete(key);
  else all.set(key, now);
  return all;
}

export const entriesOf = (rows: Rows): Set<string> =>
  new Set([...rows].map(([key, { value }]) => `(${value}, ${key})`));
