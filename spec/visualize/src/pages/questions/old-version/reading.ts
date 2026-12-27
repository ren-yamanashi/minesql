/** The versions of the table that a column was added in and dropped in. */
export type Life = { added: number; dropped?: number };

export type Reading = "skip" | "default" | "read" | "discard";

/** How a column is read from a record of the version. */
export function readingOf({ added, dropped }: Life, version: number): Reading {
  if (dropped !== undefined && dropped <= version) return "skip";
  if (added > version) return "default";
  return dropped === undefined ? "read" : "discard";
}
