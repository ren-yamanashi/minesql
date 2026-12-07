// Readers of the values of a YAML document written by hand (a model of models/); `where` names the value in the errors.
import { isRecord, text } from "../c4/yaml-values.ts";

/** The mapping, which may have none but the `keys`. */
export function only(value: unknown, keys: string[], where: string): Record<string, unknown> {
  if (!isRecord(value)) throw new Error(`${where}: not a mapping`);
  const unknown = Object.keys(value).filter((key) => !keys.includes(key));
  if (unknown.length > 0) throw new Error(`${where}: unknown keys ${unknown.join(", ")}`);
  return value;
}

/** Each item of the list read by `read`; none when there is no list. */
export function list<T>(value: unknown, where: string, read: (item: unknown, at: string) => T): T[] {
  if (value === undefined) return [];
  if (!Array.isArray(value)) throw new Error(`${where}: not a list`);
  return value.map((item, index) => read(item, `${where} ${index}`));
}

/** A number of 0 or more. */
export function count(value: unknown, where: string): number {
  if (typeof value !== "number" || !Number.isFinite(value) || value < 0) throw new Error(`${where}: not a number`);
  return value;
}

/** The texts of the entry under those of `keys` it has. */
export function texts<K extends string>(
  entry: Record<string, unknown>,
  keys: K[],
  where: string,
): Partial<Record<K, string>> {
  return Object.fromEntries(
    keys.flatMap((key) => (entry[key] === undefined ? [] : [[key, text(entry[key], `${where} ${key}`)]])),
  ) as Partial<Record<K, string>>;
}

/** The flags (true or false) of the entry under those of `keys` it has. */
export function flags<K extends string>(
  entry: Record<string, unknown>,
  keys: K[],
  where: string,
): Partial<Record<K, boolean>> {
  return Object.fromEntries(
    keys.flatMap((key) => {
      const value = entry[key];
      if (value === undefined) return [];
      if (typeof value !== "boolean") throw new Error(`${where} ${key}: not true or false`);
      return [[key, value]];
    }),
  ) as Partial<Record<K, boolean>>;
}
