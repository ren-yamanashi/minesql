import { DISK_EXTENTS, EXTENT } from "./scale";

export const WIDTH = 1120;
/** The rows of the extents, one page a cell, between the names of the extents and those of their lists. */
export const GRID = { x: 72, y: 34, cell: 46, row: 32, height: 26, right: 72 + EXTENT * 46 };
export const HEIGHT = GRID.y + DISK_EXTENTS * GRID.row + 16;
/** The panels at the right of the rows. */
export const PANEL = { x: 660, width: WIDTH - 660 - 4 };
export const PANELS = {
  space: { y: 6, height: 134 },
  branch: { y: 152, height: 134 },
  leaf: { y: 298, height: 134 },
} as const;

export const cellOf = (page: number): { x: number; y: number } => ({
  x: GRID.x + (page % EXTENT) * GRID.cell,
  y: GRID.y + Math.floor(page / EXTENT) * GRID.row,
});
