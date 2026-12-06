import type { LayoutField } from "../../site/layouts.ts";
import { fill, type UiTexts } from "../../site/ui-texts.ts";

const escape = (text: string) =>
  text.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");

/** Markdown of a cell (text and code spans) as HTML. */
export function inlineHtml(markdown: string): string {
  return markdown
    .split(/(`[^`]+`)/)
    .map((part) => (/^`[^`]+`$/.test(part) ? `<code>${escape(part.slice(1, -1))}</code>` : escape(part)))
    .join("");
}

/** What the tooltip of a field says, in `words`: its offset (when the table has one), its size and its meaning. */
export function fieldHtml(field: LayoutField, words: UiTexts["layouts"]): string {
  const place = [
    ...(field.offset === undefined ? [] : [fill(words.offset, { offset: escape(field.offset) })]),
    fill(words.size, { size: escape(field.size) }),
  ].join(words.separator);
  return [
    `<p class="tooltip-place">${place}</p>`,
    ...(field.meaning ? [`<p>${inlineHtml(field.meaning)}</p>`] : []),
  ].join("");
}
