import type { LinkSideName, PlacedItem } from "../../site/link-layout.ts";
import type { PageLinkLine, PageLinks } from "../../site/links.ts";
import { fill, type UiTexts } from "../../site/ui-texts.ts";
import type { TextGroup } from "../ui/diagram-text.ts";

/** An item of a drawing of links by its side and name. */
export const itemKey = (side: LinkSideName, name: string) => `${side}\n${name}`;

/** The column of the grid a side's items stand in: the lines run in the one between. */
export const sideColumn = (side: LinkSideName) => (side === "left" ? 1 : 3);

/**
 * The grid lines (from 1) of the rows of the drawing: on a narrow screen, a label has a row of its own below the row of
 * its line, as wide as the drawing; on a wider one it stands over its line.
 */
export function gridRows(links: PageLinks, narrow: boolean) {
  const labelled = narrow ? links.lines.flatMap((line) => (line.label === undefined ? [] : [line.row ?? 0])) : [];
  const start = (row: number) => row + 1 + labelled.filter((before) => before < row).length;
  return {
    count: links.rows + labelled.length,
    start,
    /** The rows of an item, through the items inside it and the label below the last of them. */
    item: (item: PlacedItem) =>
      `${start(item.row)} / ${start(item.lastRow) + 1 + (item.box && labelled.includes(item.lastRow) ? 1 : 0)}`,
    label: (row: number) => (narrow ? start(row) + 1 : start(row)),
  };
}

/** What the reader's choice of an item lights: the item, the lines that join it, and the items at their other ends. */
export function lit(links: PageLinks, chosen: string | undefined) {
  const lines = links.lines.filter(
    (line) => chosen === itemKey("left", line.left) || chosen === itemKey("right", line.right),
  );
  const items = new Set([
    ...lines.map((line) => itemKey("left", line.left)),
    ...lines.map((line) => itemKey("right", line.right)),
  ]);
  return { lines: new Set(lines), items };
}

/** The other ends of the lines of the chosen item, as a screen reader reads them, in the order of the lines. */
export function chosenText(links: PageLinks, chosen: string | undefined, words: UiTexts["links"]): string {
  if (chosen === undefined) return "";
  const [side, name = ""] = chosen.split("\n");
  const others = links.lines.flatMap((line) => {
    if (side === "left" && line.left === name) return [line.right];
    if (side === "right" && line.right === name) return [line.left];
    return [];
  });
  return fill(words.chosen, { name: plain(name), others: others.map(plain).join(words.separator) });
}

/** What the drawing shows, as lists: its lines with their labels, then the items no line joins. */
export function linksText(links: PageLinks, words: UiTexts["links"]): TextGroup[] {
  const lineText = (line: PageLinkLine) => {
    const ends = { left: plain(line.left), right: plain(line.right) };
    return line.label === undefined
      ? fill(words.line, ends)
      : fill(words.labelled, { ...ends, label: plain(line.label) });
  };
  return [
    {
      heading: words.lines,
      items: links.lines.map((line) => ({ key: `${line.left}\n${line.right}`, text: lineText(line), children: [] })),
    },
    {
      heading: words.alone,
      items: links.items
        .filter((item) => !item.linked && !item.box)
        .map((item) => ({ key: itemKey(item.side, item.name), text: plain(item.name), children: [] })),
    },
  ];
}

/** The path of a line from the right edge of its left item to the left edge of its right item: straight along a row. */
export function linePath(from: { x: number; y: number }, to: { x: number; y: number }): string {
  if (Math.abs(from.y - to.y) < 0.5) return `M ${from.x} ${from.y} H ${to.x}`;
  const middle = (from.x + to.x) / 2;
  return `M ${from.x} ${from.y} C ${middle} ${from.y}, ${middle} ${to.y}, ${to.x} ${to.y}`;
}

/** Markdown without its code spans' backticks, for a screen reader. */
const plain = (markdown: string) => markdown.replaceAll("`", "");
