import type { Dml } from "../simulate/dml";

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

/**
 * The new version of each row that the DML of the transaction changes, in the order of the changes. An update of the
 * primary key is a deletion and an insertion: rule `row-log-records`.
 */
export function versionsOf(dml: Dml, by: number, rows: Rows): [number, Version | undefined][] {
  if (dml.kind === "delete") return [[dml.key, undefined]];
  if (dml.kind !== "update id") return [[dml.key, { value: dml.value, by }]];
  const value = rows.get(dml.key)?.value ?? Number.NaN;
  return [
    [dml.key, undefined],
    [dml.newKey, { value, by }],
  ];
}

export const entriesOf = (rows: Rows): Set<string> =>
  new Set([...rows].map(([key, { value }]) => `(${value}, ${key})`));
