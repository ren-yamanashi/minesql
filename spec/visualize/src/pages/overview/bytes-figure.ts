import { canFold, foldRows, rowBits, scaledSpans } from "../layouts/geometry";
import type { ByteCell, Bytes } from "./bytes";
import type { Box } from "../../map/view";
import type { Opening } from "./node-figure";

const WIDTH = 1120;
const MIN_CELL = 104;
const MIN_WHOLE = 60;
/** Room over the cells for the title, the values and what the numbers count from. */
export const CELLS_TOP = 124;
const ROW_HEIGHT = 124;
/** Room over the units of a cell for its offset. */
const OFFSET_HEIGHT = 22;
export const UNITS_HEIGHT = 44;

/** One cell, or the part of it on one row, with the box of its bytes. */
export type Piece = { cell: ByteCell; box: Box; bits?: number; isFirst: boolean };

/** Folds the band at a fixed number of bytes where all lengths are known, and keeps it on one row otherwise. */
export function piecesOf(cells: ByteCell[]): Piece[] {
  const boxAt = (row: number, x: number, width: number): Box => ({
    x,
    y: CELLS_TOP + row * ROW_HEIGHT + OFFSET_HEIGHT,
    width,
    height: UNITS_HEIGHT,
  });
  if (!canFold(cells)) {
    return scaledSpans(cells, WIDTH, MIN_CELL).map(({ left, width }, at) => ({
      cell: cells[at],
      box: boxAt(0, left, width),
      bits: cells[at].bits,
      isFirst: true,
    }));
  }
  const perRow = rowBits(cells, WIDTH, MIN_CELL, MIN_WHOLE);
  return foldRows(cells, perRow).flatMap(({ pieces }, row) =>
    pieces.map(({ cell, left, bits, first }) => ({
      cell,
      box: boxAt(row, (left / perRow) * WIDTH, (bits / perRow) * WIDTH),
      bits,
      isFirst: first,
    })),
  );
}

export const bytesOpenings = ({ cells }: Bytes): Opening[] =>
  piecesOf(cells).flatMap(({ cell: { opens }, box, isFirst }) =>
    opens === undefined || !isFirst ? [] : [{ step: opens, box }],
  );
