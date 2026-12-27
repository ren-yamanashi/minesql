export const LARGEST = 999;

/** The key the reader has typed, or nothing when it is not one the operations take. */
export const keyOf = (text: string): number | undefined => {
  const key = Number(text);
  return text !== "" && Number.isInteger(key) && key >= 1 && key <= LARGEST ? key : undefined;
};
