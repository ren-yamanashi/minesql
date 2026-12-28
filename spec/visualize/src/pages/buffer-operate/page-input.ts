import { PAGES } from "./scale";

/** The page of the text, or nothing when the data file has no such page. */
export function pageOf(text: string): number | undefined {
  const page = Number(text);
  return Number.isInteger(page) && page >= 1 && page <= PAGES ? page : undefined;
}
