/**
 * The name a diagram label and a list item are compared by: line breaks become spaces and parenthesized notes are
 * dropped, so that `リクエストハンドラ (種別ごと)` and `リクエストハンドラ` compare equal.
 */
export function comparableName(text: string): string {
  return text
    .replace(/<br\s*\/?>/g, " ")
    .replace(/\s*[(（][^()（）]*[)）]/g, "")
    .replace(/\s+/g, " ")
    .trim();
}

/** A label for display: line breaks of the mermaid label (`<br/>`) become spaces. */
export function displayLabel(label: string): string {
  return label
    .replace(/<br\s*\/?>/g, " ")
    .replace(/\s+/g, " ")
    .trim();
}

const namedCharacters: Record<string, string> = { amp: "&", lt: "<", gt: ">", quot: '"', apos: "'", nbsp: " " };

/**
 * A label as mermaid's parser gives it, with its characters as they are drawn: mermaid keeps the entities written in the
 * source (`#60;`, `#lt;`) as markers of its own, and escapes `<`, `>`, `&` and `"` as HTML entities.
 */
export function labelText(label: string): string {
  return label
    .replaceAll(/ﬂ°°(\d+)¶ß/g, (_, code: string) => String.fromCodePoint(Number(code)))
    .replaceAll(/ﬂ°(\w+)¶ß/g, (marker: string, name: string) => namedCharacters[name] ?? marker)
    .replaceAll(/&(amp|lt|gt|quot|apos|nbsp);/g, (_, name: string) => namedCharacters[name] ?? "")
    .replaceAll(/&#(\d+);/g, (_, code: string) => String.fromCodePoint(Number(code)));
}

/** The first entry whose name compares equal to the label (see comparableName). */
export function findByLabel<T extends { name: string }>(entries: T[], label: string): T | undefined {
  const key = comparableName(label);
  return entries.find((entry) => comparableName(entry.name) === key);
}
