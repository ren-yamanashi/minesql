import { PAGES } from "../buffer-operate/scale";
import type { Box } from "../../map/view";
import { CLEANER_BOX, LIST_BOXES, pool } from "./levels";

export type Point = { x: number; y: number };

export const CELL = { width: 56, height: 34 };
export const TILE = { width: 70, height: 66 };
export const CHIP = { width: 70, height: 50 };

const STEP = 76;
/** Where the contents of a wide box start, right of its name. */
const AFTER_NAME = 170;
/** Where the contents of a narrow box start, below its name. */
const BELOW_NAME = 44;
export const PAD = 16;

const { table, lru, free, flush } = LIST_BOXES;

const middleY = (box: Box, height: number): number => box.y + (box.height - height) / 2;

/** The pages that the page table can have, in the order of their IDs. */
export const cells: { page: number; box: Box }[] = Array.from({ length: PAGES }, (_, at) => ({
  page: at + 1,
  box: { x: table.x + AFTER_NAME + at * CELL.width, y: middleY(table, CELL.height), ...CELL },
}));

const tilesFrom = (ids: readonly number[], x: number, y: number): { id: number; box: Box }[] =>
  ids.map((id, at) => ({ id, box: { x: x + at * STEP, y, ...TILE } }));

const lruTiles = tilesFrom(pool.lru, lru.x + AFTER_NAME, middleY(lru, TILE.height));

/** The blocks that the narrow box of the free list has side by side. */
const FREE_PER_ROW = 3;
const GAP = STEP - TILE.width;

const freeTiles = Array.from({ length: Math.ceil(pool.free.length / FREE_PER_ROW) }, (_, row) =>
  tilesFrom(
    pool.free.slice(row * FREE_PER_ROW, (row + 1) * FREE_PER_ROW),
    free.x + (free.width - FREE_PER_ROW * STEP + GAP) / 2,
    free.y + BELOW_NAME + row * (TILE.height + GAP),
  ),
).flat();

/** Every block of the pool once, in the list that holds it and at its place in that list. */
export const tiles = [...lruTiles, ...freeTiles];

/** The entries of the flush list in its order, which are blocks of the LRU list. */
export const chips: { id: number; box: Box }[] = pool.flush.map((id, at) => ({
  id,
  box: { x: flush.x + AFTER_NAME + at * STEP, y: middleY(flush, CHIP.height), ...CHIP },
}));

export type Link = { from: Point; to: Point };

const tileOf = (id: number | undefined): Box | undefined => tiles.find((tile) => tile.id === id)?.box;

/** From each page of the page table that is in the pool to the block that holds it. */
export const tableLinks: Link[] = cells.flatMap(({ page, box }) => {
  const tile = tileOf(pool.table[page]);
  if (tile === undefined) return [];
  return [
    { from: { x: box.x + CELL.width / 2, y: box.y + CELL.height }, to: { x: tile.x + TILE.width / 2, y: tile.y } },
  ];
});

/** Left of the middle of a block, where the arrow of the page cleaner leaves room. */
const BELOW = -12;

/** From each entry of the flush list to the same block in the LRU list. */
export const flushLinks: Link[] = chips.flatMap(({ id, box }) => {
  const tile = tileOf(id);
  if (tile === undefined) return [];
  return [
    {
      from: { x: box.x + CHIP.width / 2, y: box.y },
      to: { x: tile.x + TILE.width / 2 + BELOW, y: tile.y + TILE.height },
    },
  ];
});

/** An arrow with its head at the end of the path, and the text at the middle of it. */
export type Arrow = { path: string; text: string; x: number; y: number };

const between = (lru.x + lru.width + free.x) / 2;
const tileTop = middleY(lru, TILE.height);

/** What moves a block from one of the two lists to the other, in the room between them. */
const moves: Arrow[] = [
  { path: `M${free.x - 3} ${tileTop + 20} H${lru.x + lru.width + 5}`, text: "読み込む", x: between, y: tileTop + 12 },
  { path: `M${lru.x + lru.width + 3} ${tileTop + 46} H${free.x - 5}`, text: "追い出す", x: between, y: tileTop + 64 },
];

function cleanerArrows(): Arrow[] {
  const tail = lruTiles.at(-1)?.box;
  const last = chips.at(-1)?.box;
  const from = CLEANER_BOX.x + 14;
  const arrows: Arrow[] = [];
  if (tail !== undefined) {
    const to = tail.x + TILE.width / 2 + 16;
    const turn = CLEANER_BOX.y - 38;
    arrows.push({
      path: `M${from} ${CLEANER_BOX.y - 2} V${turn} H${to} V${tail.y + TILE.height + 5}`,
      text: "空きブロックを作る",
      x: (from + to) / 2,
      y: turn - 7,
    });
  }
  if (last !== undefined) {
    const y = last.y + CHIP.height / 2;
    arrows.push({
      path: `M${CLEANER_BOX.x - 2} ${y} H${last.x + CHIP.width + 6}`,
      text: "末尾からディスクへ書き出す",
      x: (CLEANER_BOX.x + last.x + CHIP.width) / 2,
      y: y - 8,
    });
  }
  return arrows;
}

export const arrows: Arrow[] = [...moves, ...cleanerArrows()];
