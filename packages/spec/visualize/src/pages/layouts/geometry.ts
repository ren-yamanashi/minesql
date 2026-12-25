import type { Cell } from "./band";

export type Span = { left: number; width: number };

const place = (widths: number[]): Span[] => {
  let left = 0;
  return widths.map((width) => {
    const span = { left, width };
    left += width;
    return span;
  });
};

export function equalSpans(cells: Cell[], width: number): Span[] {
  return place(cells.map(() => width / cells.length));
}

/**
 * Widths in proportion to the lengths, in which no cell gets narrower than `min`.
 * A cell of no known length gets the average width: there is nothing to be in proportion to, and a narrow one would look short.
 */
export function scaledSpans(cells: Cell[], width: number, min: number): Span[] {
  if (cells.length * min >= width) return equalSpans(cells, width);
  const scaled = new Set(cells.filter((cell) => cell.kind === "fixed"));
  if (scaled.size === 0) return equalSpans(cells, width);
  const unscaled = (cell: Cell): number => (cell.bits === undefined ? width / cells.length : min);
  // Every round takes at least one cell out of the proportion, so this ends
  for (;;) {
    const total = [...scaled].reduce((sum, cell) => sum + (cell.bits ?? 0), 0);
    const taken = cells.filter((cell) => !scaled.has(cell)).reduce((sum, cell) => sum + unscaled(cell), 0);
    const perBit = (width - taken) / total;
    const narrow = [...scaled].filter((cell) => (cell.bits ?? 0) * perBit < min);
    if (narrow.length === 0 || narrow.length === scaled.size) {
      return place(cells.map((cell) => (scaled.has(cell) ? (cell.bits ?? 0) * perBit : unscaled(cell))));
    }
    for (const cell of narrow) scaled.delete(cell);
  }
}

export type Piece = { cell: Cell; left: number; bits: number; first: boolean; last: boolean };
export type Row = { start?: number; pieces: Piece[] };

/** Only fields that follow each other with known lengths can be folded at a fixed number of bits. */
export function canFold(cells: Cell[]): boolean {
  return cells.every((cell, index) => {
    const next = cells[index + 1];
    if (cell.kind !== "fixed") return false;
    if (next === undefined || cell.start === undefined || next.start === undefined) return true;
    return cell.start + (cell.bits ?? 0) === next.start;
  });
}

/**
 * How many bits go on one row. A layout stays on one row while its shortest cell is at least `minWhole` wide.
 * When it has to be folded anyway, a row is a power of two bytes in which the shortest cell is at least `min` wide.
 */
export function rowBits(cells: Cell[], width: number, min: number, minWhole: number): number {
  const lengths = cells.map((cell) => cell.bits ?? 0);
  const total = lengths.reduce((sum, bits) => sum + bits, 0);
  const shortest = Math.min(...lengths);
  if ((shortest * width) / total >= minWhole) return total;
  return [256, 128, 64, 32, 16].find((bits) => bits < total && (shortest * width) / bits >= min) ?? 8;
}

export function foldRows(cells: Cell[], perRow: number): Row[] {
  const rows: Row[] = [];
  const origin = cells[0]?.start;
  let at = 0;
  for (const cell of cells) {
    let left = cell.bits ?? 0;
    while (left > 0) {
      const column = at % perRow;
      if (column === 0) rows.push({ start: origin === undefined ? undefined : origin + at, pieces: [] });
      const bits = Math.min(left, perRow - column);
      const first = left === cell.bits;
      left -= bits;
      at += bits;
      rows.at(-1)?.pieces.push({ cell, left: column, bits, first, last: left === 0 });
    }
  }
  return rows;
}
