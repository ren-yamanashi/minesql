/** Words as the filter of the claims compares them: full-width letters and digits as half-width ones, in lower case. */
export const searchWords = (text: string): string => text.normalize("NFKC").toLowerCase();

/** The words the reader typed, split at spaces (a full-width space too); none for blank input. */
export function queryWords(query: string): string[] {
  return searchWords(query)
    .split(/\s+/)
    .filter((word) => word !== "");
}

/** Whether a claim's words (normalized, see searchWords) contain every word of the query. */
export const containsAll = (search: string, words: string[]): boolean => words.every((word) => search.includes(word));

/** What the filter shows of the groups of claims: the indexes of the claims of each group it shows, and how many of all. */
export interface FilteredClaims {
  shown: number[][];
  count: number;
  total: number;
}

export function filterClaims(groups: { claims: { search: string }[] }[], query: string): FilteredClaims {
  const words = queryWords(query);
  const shown = groups.map((group) =>
    group.claims.flatMap((claim, index) => (containsAll(claim.search, words) ? [index] : [])),
  );
  return {
    shown,
    count: shown.reduce((sum, indexes) => sum + indexes.length, 0),
    total: groups.reduce((sum, group) => sum + group.claims.length, 0),
  };
}
