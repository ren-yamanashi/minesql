import { midpointOf, type Pool } from "./pool";
import { BLOCKS, PAGES } from "./scale";

const SLOT = 68;

/** The left end and the width of what the rows hold, after the names of the rows. */
export const ROW = { x: 124, width: BLOCKS * SLOT };
export const WIDTH = ROW.x + ROW.width;
export const HEIGHT = 560;
export const BLOCK = { width: 62, height: 78 };
export const CELL = { width: ROW.width / PAGES, height: 40 };
export const CHIP = { width: BLOCK.width, height: 40 };

/** The tops of the rows of the picture. */
export const ROWS = { table: 22, lru: 128, free: 246, flush: 362, files: 448, data: 516 };

export type Point = { x: number; y: number };

const slotX = (at: number): number => ROW.x + at * SLOT + (SLOT - BLOCK.width) / 2;

/** Where the block read into stands: at the end of the row of the free list, apart from the list. */
export const readyPlace: Point = { x: slotX(BLOCKS - 1), y: ROWS.free };

/** Where each block stands: in the row of the list it is in, at its place in the list. */
export function placeBlocks(pool: Pool): Map<number, Point> {
  const places = new Map<number, Point>();
  pool.lru.forEach((id, at) => places.set(id, { x: slotX(at), y: ROWS.lru }));
  pool.free.forEach((id, at) => places.set(id, { x: slotX(at), y: ROWS.free }));
  if (pool.ready !== undefined) places.set(pool.ready, readyPlace);
  return places;
}

/** Where the entries of the flush list stand, by their blocks. */
export const placeFlush = (pool: Pool): Map<number, Point> =>
  new Map(pool.flush.map((id, at) => [id, { x: slotX(at), y: ROWS.flush }]));

/** The left end of the cell of a page, in the page table and in the data file. */
export const pageX = (page: number): number => ROW.x + (page - 1) * CELL.width;

export type Span = { from: number; to: number };

/** The two sublists of the LRU list as spans of x, or nothing while the list has no midpoint. */
export function sublistsOf(pool: Pool): { new: Span; old: Span } | undefined {
  const at = midpointOf(pool);
  if (at === pool.lru.length) return undefined;
  const edge = ROW.x + at * SLOT;
  return { new: { from: ROW.x, to: edge }, old: { from: edge, to: ROW.x + pool.lru.length * SLOT } };
}
