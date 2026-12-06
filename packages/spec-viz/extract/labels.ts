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
  return label.replace(/<br\s*\/?>/g, " ").trim();
}

export interface Described {
  name: string;
  description: string[];
}

/** The first entry whose name compares equal to the label (see comparableName). */
export function findByLabel<T extends Described>(entries: T[], label: string): T | undefined {
  const key = comparableName(label);
  return entries.find((entry) => comparableName(entry.name) === key);
}
