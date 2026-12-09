import type { Rewording } from "../c4/texts-yaml-coverage.ts";

/** A change to a text: its characters from `start` up to `end` written as `text`. */
export interface TextEdit {
  start: number;
  end: number;
  text: string;
}

/** The changes the site makes to a text of the specification it shows (see textEdits and rewordedEdits). */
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
 * last, so that the outer of two such parentheses one inside the other), with the spaces that go with it (see
 * spacedRange). A parenthesis in a code span is code, not a parenthesis of the text. Undefined when there is none.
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
  return found && spacedRange(text, found.open, found.close + 1);
}

/**
 * The characters of the text from `from` up to `to` with the spaces that go when the site leaves them out: the spaces
 * before them, and the spaces after them too when they start the text, and when the characters they stand between are
 * both full-width, as the specification puts no space between two of them.
 */
function spacedRange(text: string, from: number, to: number): { start: number; end: number } {
  const start = from - (/\s*$/.exec(text.slice(0, from))?.[0].length ?? 0);
  const spaces = /^\s*/.exec(text.slice(to))?.[0].length ?? 0;
  const between = isWide(text[start - 1]) && isWide(text[to + spaces]);
  return { start, end: to + (start === 0 || between ? spaces : 0) };
}

const isWide = (char: string | undefined): boolean => char !== undefined && /[^\x00-\x7F]/.test(char);

/** The places in the text where the words start, those of overlapping words included. */
function placesOf(text: string, words: string): number[] {
  const places: number[] = [];
  for (let at = text.indexOf(words); at !== -1; at = text.indexOf(words, at + 1)) places.push(at);
  return places;
}

/** The code spans of the text with their backticks, read as comparisonRange reads them: an unclosed one to its end. */
function codeSpans(text: string): { start: number; end: number }[] {
  const ticks = placesOf(text, "`");
  return ticks.flatMap((start, index) =>
    index % 2 === 0 ? [{ start, end: (ticks[index + 1] ?? text.length - 1) + 1 }] : [],
  );
}

/**
 * What keeps the page from making the rewordings to the text: words the text has not once, words that start or end in
 * a code span (the page does not cut one), and the words of two rewordings that overlap.
 */
export function rewordingErrors(text: string, rewordings: Rewording[]): string[] {
  const spans = codeSpans(text);
  const inSpan = (at: number) => spans.some((span) => at > span.start && at < span.end);
  const errors: string[] = [];
  const found: { words: string; start: number; end: number }[] = [];
  for (const { words } of rewordings) {
    const places = placesOf(text, words);
    const [start] = places;
    if (start === undefined || places.length > 1) {
      errors.push(`has ${words} ${places.length} times, not once`);
      continue;
    }
    const end = start + words.length;
    if (inSpan(start) || inSpan(end)) errors.push(`has ${words} in a code span`);
    found.push({ words, start, end });
  }
  found.sort((a, b) => a.start - b.start);
  found.forEach((one, index) => {
    const next = found[index + 1];
    if (next && next.start < one.end) errors.push(`has ${one.words} and ${next.words} overlapping`);
  });
  return errors;
}

/**
 * The edits that make the rewordings the text has once (see rewordingErrors): each one's words written as its `with`,
 * or left out with the spaces that go with them (see spacedRange) when it has none. No edit takes the spaces another
 * takes, nor the words of another.
 */
function rewordEdits(text: string, rewordings: Rewording[]): TextEdit[] {
  const found = rewordings
    .flatMap(({ words, with: written = "" }) => {
      const places = placesOf(text, words);
      const [start] = places;
      return start === undefined || places.length > 1 ? [] : [{ start, end: start + words.length, text: written }];
    })
    .sort((a, b) => a.start - b.start);
  let last = 0;
  return found.map((edit, index) => {
    const range = edit.text === "" ? spacedRange(text, edit.start, edit.end) : edit;
    const start = Math.max(range.start, last);
    last = Math.min(range.end, found[index + 1]?.start ?? text.length);
    return { start, end: last, text: edit.text };
  });
}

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

/** The edits, and the site's title words in place of the specification's wherever the rest of the text has them. */
function withTitleEdits(text: string, edits: TextEdit[]): TextEdit[] {
  const titles = titleEdits(text).filter((title) =>
    edits.every((edit) => title.end <= edit.start || title.start >= edit.end),
  );
  return [...edits, ...titles];
}

/**
 * The edits the site makes to a text of the specification it shows: the text's comparison with MySQL left out when it
 * is `trimmed` (see comparisonRange), and the site's title words in place of the specification's wherever the rest of
 * the text has them.
 */
export function textEdits(text: string, trimmed: boolean): TextEdit[] {
  const range = trimmed ? comparisonRange(text) : undefined;
  return withTitleEdits(text, range ? [{ ...range, text: "" }] : []);
}

/**
 * The edits the site makes to a text of the specification it shows reworded: the rewordings (see rewordEdits), and the
 * site's title words in place of the specification's wherever the rest of the text has them.
 */
export function rewordedEdits(text: string, rewordings: Rewording[]): TextEdit[] {
  return withTitleEdits(text, rewordEdits(text, rewordings));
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
