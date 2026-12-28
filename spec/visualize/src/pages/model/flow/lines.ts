export const FONT_SIZE = 13;
/** The width that a line of a step keeps to, but for a phrase that is longer by itself. */
export const MOST_WIDTH = 12 * FONT_SIZE;

/** The width of a text before it is drawn, as a browser that could measure it is not there in tests. */
export const widthOf = (text: string): number =>
  [...text].reduce((sum, letter) => sum + (letter > "\u00ff" ? FONT_SIZE : FONT_SIZE * 0.62), 0);

const HIRAGANA = String.raw`\p{sc=Hiragana}+`;
const WORD = String.raw`[^\s\p{sc=Hiragana}()「」、。]+`;
/** The hiragana after a word, which are mostly its particle or its ending, up to a word like その that goes with what follows it. */
const ENDING = String.raw`(?:(?![そこどあ]の)\p{sc=Hiragana})+`;
/** A word with its ending. Words with only a space between them are one, like ページ ID and 64 − 閾値, as the space is there for the change of the width of the letters. */
const INFLECTED = String.raw`${WORD}(?: ${WORD})*[)」]*(?:\s?${ENDING})?`;
/** Where the stem of a verb goes on with another word, like 切り替える and 空きページ. */
const JOINT = String.raw`(?<=\p{sc=Han}[いきぎしちびみりえけげせてねべめれ])(?=[\p{sc=Han}\p{sc=Katakana}])`;
/** What a line does not break in. Hiragana with no word before them, like その, go with the word after them. */
const PHRASES = new RegExp(
  String.raw`[(「]*(?:${HIRAGANA}\s?)?${INFLECTED}(?:${JOINT}${INFLECTED})*[)」、。]*|[(「]*${HIRAGANA}[)」、。]*|\s+|.`,
  "gu",
);

function wrap(text: string, most: number): string[] {
  const lines = [""];
  for (const phrase of text.match(PHRASES) ?? []) {
    const line = lines[lines.length - 1];
    if (line !== "" && widthOf((line + phrase).trimEnd()) > most) lines.push(phrase.trimStart());
    else lines[lines.length - 1] = line + phrase;
  }
  return lines.map((line) => line.trim()).filter((line) => line !== "");
}

/**
 * The text of a step in lines that break between phrases.
 * The lines are of about the same width, since a short last line would leave a diamond larger than its text needs.
 */
export function linesOf(text: string): string[] {
  const widest = wrap(text, MOST_WIDTH);
  for (let most = widthOf(text) / widest.length; most < MOST_WIDTH; most += FONT_SIZE / 2) {
    const lines = wrap(text, most);
    if (lines.length <= widest.length) return lines;
  }
  return widest;
}
