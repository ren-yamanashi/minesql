import type { LayoutField } from "../../site/layouts.ts";
import { fill, type UiTexts } from "../../site/ui-texts.ts";
import { textPieces } from "../ui/text-pieces.ts";

const escape = (text: string) =>
  text.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");

/** The pieces of the text as HTML: escaped words, line breaks, and the places a word may break (see textPieces). */
const pieces = (text: string) =>
  textPieces(text)
    .map((piece) => (piece.kind === "words" ? escape(piece.text) : piece.kind === "line" ? "<br>" : "<wbr>"))
    .join("");

/** Markdown of a cell (text, code spans and line breaks as `\n`) as HTML. */
export function inlineHtml(markdown: string): string {
  return markdown
    .split(/(`[^`]+`)/)
    .map((part) => (/^`[^`]+`$/.test(part) ? `<code>${pieces(part.slice(1, -1))}</code>` : pieces(part)))
    .join("");
}

/**
 * What the tooltip of a field says, in `words`: its offset (when the table has one), its size (when it has one: a cell
 * of a band of items has none) and its meaning.
 */
export function fieldHtml(
  field: Pick<LayoutField, "offset" | "meaning"> & { size?: string | undefined },
  words: UiTexts["layouts"],
): string {
  const place = [
    ...(field.offset === undefined ? [] : [fill(words.offset, { offset: escape(field.offset) })]),
    ...(field.size === undefined ? [] : [fill(words.size, { size: escape(field.size) })]),
  ].join(words.separator);
  return [
    ...(place === "" ? [] : [`<p class="tooltip-place">${place}</p>`]),
    ...(field.meaning ? [`<p>${inlineHtml(field.meaning)}</p>`] : []),
  ].join("");
}
