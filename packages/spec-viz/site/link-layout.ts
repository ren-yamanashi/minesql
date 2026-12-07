import type { LinkItem, LinkModel } from "../extract/link-model.ts";

export type LinkSideName = "left" | "right";

/** An item placed in a row of its side: a box spans its row and the rows of the items inside it (to `lastRow`). */
export interface PlacedItem {
  side: LinkSideName;
  name: string;
  detail?: string;
  /** How many boxes the item is inside. */
  depth: number;
  row: number;
  lastRow: number;
  box: boolean;
  /** Whether a line joins the item. */
  linked: boolean;
}

/** A line between two items by their names; `row` when both items stand in that row and the line runs along it. */
export interface PlacedLine {
  left: string;
  right: string;
  row?: number;
}

/**
 * The rows of a drawing of links, from 0: the titles of the sides in the first row when a side has one, then the items
 * of each side in the order written.
 */
export interface LinkLayout {
  rows: number;
  titleRow?: number;
  items: PlacedItem[];
  lines: PlacedLine[];
}

interface Flat {
  name: string;
  detail?: string;
  depth: number;
  /** The index of the last item inside it, or its own. */
  last: number;
}

function flatten(items: LinkItem[], depth = 0, out: Flat[] = []): Flat[] {
  for (const item of items) {
    const at = out.push({
      name: item.name,
      ...(item.detail === undefined ? {} : { detail: item.detail }),
      depth,
      last: 0,
    });
    flatten(item.items, depth + 1, out);
    const own = out[at - 1];
    if (own) own.last = out.length - 1;
  }
  return out;
}

/**
 * The lines that run along a row: of the lines whose two items have no other line, the longest run in which each line
 * is below the one before it on both sides, so that none of them crosses another.
 */
export function rowLines(model: LinkModel, left: string[], right: string[]): [number, number][] {
  const count = (side: "left" | "right", name: string) => model.lines.filter((line) => line[side] === name).length;
  const single = model.lines
    .filter((line) => count("left", line.left) === 1 && count("right", line.right) === 1)
    .map((line): [number, number] => [left.indexOf(line.left), right.indexOf(line.right)])
    .sort((a, b) => a[0] - b[0]);
  const runs: [number, number][][] = [];
  single.forEach((line, index) => {
    const before = runs
      .slice(0, index)
      .filter((run) => (run.at(-1)?.[1] ?? Infinity) < line[1])
      .reduce<[number, number][]>((longest, run) => (run.length > longest.length ? run : longest), []);
    runs.push([...before, line]);
  });
  return runs.reduce<[number, number][]>((longest, run) => (run.length > longest.length ? run : longest), []);
}

/**
 * Places the items of each side in rows, in the order written, leaving rows empty on one side so that the two items of
 * each line of rowLines stand in one row.
 */
export function linkLayout(model: LinkModel): LinkLayout {
  const left = flatten(model.left.items);
  const right = flatten(model.right.items);
  const anchors = rowLines(
    model,
    left.map((item) => item.name),
    right.map((item) => item.name),
  );
  const titled = model.left.title !== undefined || model.right.title !== undefined;
  const leftRows: number[] = [];
  const rightRows: number[] = [];
  // The items after the last line that runs along a row stop at the ends of the sides.
  const stops: [number, number][] = [...anchors, [left.length, right.length]];
  let row = titled ? 1 : 0;
  let fromLeft = 0;
  let fromRight = 0;
  for (const [l, r] of stops) {
    for (let index = fromLeft; index < l; index++) leftRows[index] = row + index - fromLeft;
    for (let index = fromRight; index < r; index++) rightRows[index] = row + index - fromRight;
    row += Math.max(l - fromLeft, r - fromRight);
    if (l === left.length) break;
    leftRows[l] = row;
    rightRows[r] = row;
    row += 1;
    fromLeft = l + 1;
    fromRight = r + 1;
  }
  const linked = (side: LinkSideName, name: string) => model.lines.some((line) => line[side] === name);
  const placed = (side: LinkSideName, flat: Flat[], rows: number[]) =>
    flat.map((item, index): PlacedItem => ({
      side,
      name: item.name,
      ...(item.detail === undefined ? {} : { detail: item.detail }),
      depth: item.depth,
      row: rows[index] ?? 0,
      lastRow: rows[item.last] ?? 0,
      box: item.last !== index,
      linked: linked(side, item.name),
    }));
  const items = [...placed("left", left, leftRows), ...placed("right", right, rightRows)];
  const rowOf = (side: LinkSideName, name: string) =>
    items.find((item) => item.side === side && item.name === name)?.row;
  const lines = model.lines.map((line): PlacedLine => {
    const along = anchors.some(([l, r]) => left[l]?.name === line.left && right[r]?.name === line.right);
    const at = rowOf("left", line.left);
    return { left: line.left, right: line.right, ...(along && at !== undefined ? { row: at } : {}) };
  });
  return { rows: row, ...(titled ? { titleRow: 0 } : {}), items, lines };
}
