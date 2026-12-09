/** A change to a text: its characters from `start` up to `end` written as `text`. */
export interface TextEdit {
  start: number;
  end: number;
  text: string;
}

/** The changes the site makes to a text of the specification it shows (see textEdits). */
export type TextDisplay = (text: string) => TextEdit[];

/**
 * The words that start the titles of the items the specification pairs to tell MySQL's behavior from what MineSQL
 * changes, each with the words the site shows in their place.
 */
const titleWords: [string, string][] = [
  ["MySQL での仕様", "MySQL の仕様"],
  ["MineSQL 特有の仕様", "MineSQL の仕様"],
];

/**
 * Where the text compares MineSQL with MySQL: its last parenthesis whose words start with `MySQL` (the one that closes
 * last, so that the outer of two such parentheses one inside the other), with the spaces before it. The spaces after it
 * go too when it starts the text, and when the characters it stands between are both full-width, as the specification
 * puts no space between two of them. A parenthesis in a code span is code, not a parenthesis of the text. Undefined when
 * there is none.
 */
export function comparisonRange(text: string): { start: number; end: number } | undefined {
  const open: number[] = [];
  let found: { open: number; close: number } | undefined;
  let code = false;
  for (let index = 0; index < text.length; index++) {
    const char = text[index];
    if (char === "`") code = !code;
    if (code) continue;
    if (char === "(") open.push(index);
    const at = char === ")" ? open.pop() : undefined;
    if (at !== undefined && text.startsWith("MySQL", at + 1)) found = { open: at, close: index };
  }
  if (!found) return undefined;
  const start = found.open - (/\s*$/.exec(text.slice(0, found.open))?.[0].length ?? 0);
  const spaces = /^\s*/.exec(text.slice(found.close + 1))?.[0].length ?? 0;
  const between = isWide(text[start - 1]) && isWide(text[found.close + 1 + spaces]);
  const end = found.close + 1 + (start === 0 || between ? spaces : 0);
  return { start, end };
}

const isWide = (char: string | undefined): boolean => char !== undefined && /[^\x00-\x7F]/.test(char);

/** The edits that write the site's title words in place of the specification's wherever the text has them. */
function titleEdits(text: string): TextEdit[] {
  return titleWords.flatMap(([old, now]) => {
    const edits: TextEdit[] = [];
    for (let at = text.indexOf(old); at !== -1; at = text.indexOf(old, at + old.length)) {
      edits.push({ start: at, end: at + old.length, text: now });
    }
    return edits;
  });
}

/**
 * The edits the site makes to a text of the specification it shows: the text's comparison with MySQL left out when it
 * is `trimmed` (see comparisonRange), and the site's title words in place of the specification's wherever the rest of
 * the text has them.
 */
export function textEdits(text: string, trimmed: boolean): TextEdit[] {
  const range = trimmed ? comparisonRange(text) : undefined;
  const titles = titleEdits(text).filter((edit) => !range || edit.end <= range.start || edit.start >= range.end);
  return [...(range ? [{ ...range, text: "" }] : []), ...titles];
}

/** The text with the edits made; the edits do not overlap. */
export function applyEdits(text: string, edits: TextEdit[]): string {
  return [...edits]
    .sort((a, b) => b.start - a.start)
    .reduce((kept, edit) => kept.slice(0, edit.start) + edit.text + kept.slice(edit.end), text);
}

/** The text as the page writes it (see TextDisplay). */
export const shownText = (display: TextDisplay, text: string): string => applyEdits(text, display(text));

/** The text with the site's title words at its start in place of the specification's. */
export const shownTitle = (text: string): string => applyEdits(text, textEdits(text, false));
