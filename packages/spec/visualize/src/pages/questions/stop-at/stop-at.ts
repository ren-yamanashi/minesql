export type Mode = "GE" | "G" | "LE" | "L";

/** The index of the record a search stops at, where -1 is the infimum and the length is the supremum. */
export function stopAt(mode: Mode, keys: readonly number[], key: number): number {
  switch (mode) {
    case "GE":
      return endOf(
        keys,
        keys.findIndex((one) => one >= key),
      );
    case "G":
      return endOf(
        keys,
        keys.findIndex((one) => one > key),
      );
    case "LE":
      return keys.findLastIndex((one) => one <= key);
    case "L":
      return keys.findLastIndex((one) => one < key);
  }
}

const endOf = (keys: readonly number[], at: number): number => (at < 0 ? keys.length : at);
