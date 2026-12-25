import type { Box } from "./diagram";

export type Detail = "names" | "summary" | "full";

export const BOX_WIDTH = 232;

// These match the paddings, the font sizes and the line heights in canvas.css
const TEXT_WIDTH = BOX_WIDTH - 24;
const NAME = { font: 16, line: 22 };
const TEXT = { font: 13, line: 19 };
const HEADER_REST = 32;
const HELD_LINE = 19;
const SECTION_REST = 13;
const LIST_INDENT = 12;

/** The lines a text takes, counting a half-width character as 0.6 of a full-width one. */
export function countLines(text: string, width: number, font: number): number {
  const units = [...text].reduce((sum, char) => sum + (char.charCodeAt(0) < 0x100 ? 0.6 : 1), 0);
  return Math.max(1, Math.ceil((units * font) / (width - font)));
}

export function shownSections(box: Box, detail: Detail): Pick<Box, "summary" | "kinds" | "attributes"> {
  return {
    summary: detail === "names" ? undefined : box.summary,
    kinds: detail === "full" ? box.kinds : [],
    attributes: detail === "full" ? box.attributes : [],
  };
}

export function boxHeight(box: Box, detail: Detail): number {
  const { summary, kinds, attributes } = shownSections(box, detail);
  const list = (names: string[]): number =>
    names.length === 0
      ? 0
      : SECTION_REST +
        TEXT.line * names.reduce((sum, name) => sum + countLines(name, TEXT_WIDTH - LIST_INDENT, TEXT.font), 1);
  return (
    HEADER_REST +
    (box.held === undefined ? 0 : HELD_LINE) +
    NAME.line * countLines(box.name, TEXT_WIDTH, NAME.font) +
    (summary === undefined ? 0 : SECTION_REST + TEXT.line * countLines(summary, TEXT_WIDTH, TEXT.font)) +
    list(kinds) +
    list(attributes)
  );
}

/** The heights the boxes get when a diagram may have only `limit` of them. Each box gets one that it fits in. */
export function toSlots(heights: number[], limit: number): number[] {
  const slots = [...new Set(heights)].sort((a, b) => a - b);
  while (slots.length > limit) {
    const gaps = slots.slice(1).map((height, index) => height - slots[index]);
    slots.splice(gaps.indexOf(Math.min(...gaps)), 1);
  }
  return slots;
}
