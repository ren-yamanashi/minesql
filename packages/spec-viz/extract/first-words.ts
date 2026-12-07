/**
 * The words that name a part by its first words, and the place among the parts that start with them when they end in
 * ` @<n>` (`手順 @2`: the second of the parts that start with `手順`).
 */
export function numberedWords(words: string): { words: string; nth?: number } {
  const match = / @(\d+)$/.exec(words);
  if (!match) return { words };
  return { words: words.slice(0, match.index), nth: Number(match[1]) };
}

/**
 * The one candidate the words name: the n-th of two or more that start with them, in the order given, when they end in
 * ` @<n>`; else the one whose text is the words (`exact`) or else the one that starts with them. Undefined when none
 * does, or more than one does without a number, so that a choice by first words breaks when the specification adds a
 * part starting with the same words.
 */
export function oneStarting<T>(
  candidates: T[],
  words: string,
  text: (candidate: T) => string,
  exact = true,
): T | undefined {
  const named = numberedWords(words);
  const starting = candidates.filter((candidate) => text(candidate).startsWith(named.words));
  if (named.nth !== undefined) return starting.length > 1 ? starting[named.nth - 1] : undefined;
  const same = exact ? starting.filter((candidate) => text(candidate) === named.words) : [];
  if (same.length === 1) return same[0];
  return starting.length === 1 ? starting[0] : undefined;
}
