export type Compared = { sign: "<" | "=" | ">"; at?: number };

/** Compares two rows of cells from the first one, where a row that ends first is the smaller one. */
export function compare(left: readonly (string | number)[], right: readonly (string | number)[]): Compared {
  const length = Math.max(left.length, right.length);
  for (let at = 0; at < length; at += 1) {
    const [a, b] = [left[at], right[at]];
    if (a === b) continue;
    return { sign: a === undefined || (b !== undefined && a < b) ? "<" : ">", at };
  }
  return { sign: "=" };
}

/** The letters as the collation sees them, without case and accents. */
export const lettersOf = (text: string): string[] =>
  Array.from(text.normalize("NFD").replace(/\p{M}/gu, "").toLowerCase());
