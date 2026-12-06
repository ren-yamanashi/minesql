/**
 * The element sizes the site uses, smallest first, with the width LikeC4 gives the title (at the title's font size,
 * 19.2px) and the number of lines it shows before cutting the title with an ellipsis.
 */
const sizes = [
  { size: "xsmall", width: 148, lines: 2 },
  { size: "small", width: 204, lines: 2 },
  { size: "medium", width: 272, lines: 3 },
] as const;

export type ElementSize = (typeof sizes)[number]["size"];

const fontSize = 19.2;
// Line breaks at word boundaries leave part of a line empty; the estimate keeps a tenth of each line for them.
const usable = 0.9;

/** The smallest size that shows the whole title (the largest size for a title no size shows whole). */
export function titleSize(title: string): ElementSize {
  const width = [...title].reduce((sum, char) => sum + charWidth(char), 0) * fontSize;
  const fit = sizes.find((candidate) => width <= candidate.width * usable * candidate.lines);
  return fit?.size ?? "medium";
}

/** The width of a character in ems: a full-width character is 1, a half-width one about 0.6. */
function charWidth(char: string): number {
  return (char.codePointAt(0) ?? 0) >= 0x2e80 ? 1 : 0.6;
}
