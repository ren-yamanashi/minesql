import type { LayoutField } from "../../site/layouts.ts";

const escape = (text: string) =>
  text.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");

/** Markdown of a cell (text and code spans) as HTML. */
export function inlineHtml(markdown: string): string {
  return markdown
    .split(/(`[^`]+`)/)
    .map((part) => (/^`[^`]+`$/.test(part) ? `<code>${escape(part.slice(1, -1))}</code>` : escape(part)))
    .join("");
}

/** What the tooltip of a field says: its offset (when the table has one), its size and its meaning. */
export function fieldHtml(field: LayoutField): string {
  const place = [
    ...(field.offset === undefined ? [] : [`オフセット ${escape(field.offset)}`]),
    `大きさ ${escape(field.size)}`,
  ].join("、");
  return [
    `<p class="tooltip-place">${place}</p>`,
    ...(field.meaning ? [`<p>${inlineHtml(field.meaning)}</p>`] : []),
  ].join("");
}
