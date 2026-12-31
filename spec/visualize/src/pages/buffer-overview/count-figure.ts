import { blockOf, type Pool } from "../buffer-operate/pool";
import type { Box } from "../../map/view";

/** The pages of each index in the picture, which the pool of the simulation does not have: one of them is not a leaf page. */
export const INDEXES: readonly { id: number; pages: readonly number[]; notLeaf: number }[] = [
  { id: 1, pages: [1, 2, 3, 4], notLeaf: 1 },
  { id: 2, pages: [5, 6, 7, 8], notLeaf: 5 },
];

export const TILE = { width: 70, height: 66 };
const STEP = 76;
const FIRST = { x: 190, y: 150 };
const ROW_STEP = 112;
/** Where the counts stand, right of the widest row of blocks. */
export const COUNT = { x: 554, width: 110, height: 44 };

export type Tile = { id: number; page: number; isLeaf: boolean; box: Box };

/** An index with its pages in the pool, in the order of the LRU list, and the number that the pool keeps for it. */
export type Row = { index: number; middle: number; tiles: Tile[]; count: number };

/** The pages of the pool by their indexes, and how many leaf pages each index has there. */
export function rowsOf(pool: Pool): Row[] {
  return INDEXES.map(({ id: index, pages, notLeaf }, at) => {
    const y = FIRST.y + at * ROW_STEP;
    const tiles = pool.lru
      .map((id) => ({ id, page: blockOf(pool, id).page }))
      .filter((block): block is { id: number; page: number } => block.page !== undefined && pages.includes(block.page))
      .map(({ id, page }, place) => ({
        id,
        page,
        isLeaf: page !== notLeaf,
        box: { x: FIRST.x + place * STEP, y, ...TILE },
      }));
    return { index, middle: y + TILE.height / 2, tiles, count: tiles.filter(({ isLeaf }) => isLeaf).length };
  });
}
