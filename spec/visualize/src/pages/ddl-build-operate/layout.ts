import { EMPTY_FREE, SIZES } from "./scale";
import { type Kind, orderText, type Page, type PageRecord, type Server, topLevel } from "./server";

export type Box = { x: number; y: number; width: number };

const GAP = 12;
const LEVEL_GAP = 34;
export const TITLE_HEIGHT = 18;
export const CELL_HEIGHT = 24;
/** The bar under the records, which shows the used and the reserved bytes of the page. */
export const BAR_HEIGHT = 8;
export const PAGE_HEIGHT = TITLE_HEIGHT + CELL_HEIGHT + BAR_HEIGHT;
/** Six pages, which is as many as a level gets. */
export const WIDTH = 6 * 176 + 5 * GAP + 8;

/** The narrowest cells whose texts can be read: a number of two digits, one of three digits, and a node pointer. */
const [TWO_DIGITS, THREE_DIGITS, POINTER] = [17, 22, 26];

/** A page with the smallest records holds all the rows, and a level then has fewer pages. */
const pageWidth = ({ settings }: Server): number => (settings.size === SIZES[0] ? 220 : 176);

/** The place of each page by its number: the root at the top, and the leaves at the bottom. */
export function layoutOf(server: Server): { boxes: Map<number, Box>; height: number } {
  const { pages, root } = server;
  const width = pageWidth(server);
  const isCopied = root.records.length > 0;
  const levels = Math.max(pages.length === 0 ? 0 : topLevel(server) + 1, isCopied ? root.level : 0);
  const yOf = (row: number): number => 4 + row * (PAGE_HEIGHT + LEVEL_GAP);
  const boxes = new Map([[root.no, { x: 4, y: yOf(0), width }]]);
  for (let level = 0; level < levels; level++) {
    const ofLevel = pages.filter((page) => page.level === level);
    for (const [at, { no }] of ofLevel.entries()) {
      boxes.set(no, { x: 4 + at * (width + GAP), y: yOf(levels - level), width });
    }
  }
  return { boxes, height: yOf(levels) + PAGE_HEIGHT + 4 };
}

/** The part of the width of a page that the bytes take. */
export const widthOf = (bytes: number, { width }: Box): number => (bytes / EMPTY_FREE) * width;

function narrowest({ entry, child }: PageRecord, kind: Kind): number {
  if (child !== undefined || entry === "min") return POINTER;
  return orderText(kind, entry).length > 2 ? THREE_DIGITS : TWO_DIGITS;
}

/** The cells of the records of a page, from its left end. */
export function cellsOf({ records }: Page, box: Box, kind: Kind): { record: PageRecord; x: number; width: number }[] {
  let x = 0;
  return records.map((record) => {
    const cell = { record, x, width: Math.max(widthOf(record.size, box), narrowest(record, kind)) };
    x += cell.width;
    return cell;
  });
}
