// Readers of the values of a YAML document; `where` names the value in the errors.

export function textList(value: unknown, where: string): string[] {
  if (!Array.isArray(value)) throw new Error(`${where}: not a list`);
  return value.map((item, index) => text(item, `${where} ${index}`));
}

export function text(value: unknown, where: string): string {
  if (typeof value !== "string") throw new Error(`${where}: not a string`);
  return value;
}

export function textMapping(value: unknown, where: string): Record<string, string> {
  if (value === undefined || value === null) return {};
  if (!isRecord(value)) throw new Error(`${where}: not a mapping`);
  return Object.fromEntries(
    Object.entries(value).map(([key, text]) => {
      if (text === null) return [key, ""];
      if (typeof text !== "string") throw new Error(`${where}: the text of ${key} is not a string`);
      return [key, text];
    }),
  );
}

export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** The entries of a mapping keyed by id, each a mapping with none but the `keys`, read by `read`. */
export function entries<T>(
  value: unknown,
  where: string,
  keys: string[],
  read: (entry: Record<string, unknown>, at: string) => T,
): Record<string, T> {
  if (!isRecord(value)) throw new Error(`${where}: not a mapping`);
  return Object.fromEntries(
    Object.entries(value).map(([id, entry]) => {
      const at = `${where} ${id}`;
      if (!isRecord(entry)) throw new Error(`${at}: not a mapping`);
      const unknownKeys = Object.keys(entry).filter((key) => !keys.includes(key));
      if (unknownKeys.length > 0) throw new Error(`${at}: unknown keys ${unknownKeys.join(", ")}`);
      return [id, read(entry, at)];
    }),
  );
}
