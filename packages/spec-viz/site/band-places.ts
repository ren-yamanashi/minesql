import { type CellRef, cellKey, type PageBandBracket, type PageBandRow } from "./band-cells.ts";
import type { PageBand, PageBandLink } from "./bands.ts";

/** The units a cell without a size in units (`可変`) is drawn as wide as. */
export const textUnits = 4;

/** A position in units without the error of adding fractions (0.1 + 0.2). */
export const round = (value: number) => Math.round(value * 1e9) / 1e9;

/** Where a cell is drawn, in units from the start of the first line, and whether it is drawn shorter than it is. */
export interface Placed {
  start: number;
  end: number;
  shrunk: boolean;
}

/** What the bands show with an example on them: its bands or the band's, and the marks and lines on those. */
export interface ShownBand {
  rows: PageBandRow[];
  brackets: PageBandBracket[];
  links: PageBandLink[];
  values: Record<string, string[]>;
  lit: CellRef[];
}

export function shownBand(band: PageBand, example: number): ShownBand {
  const shown = band.examples[example];
  const own = shown?.rows !== undefined;
  return {
    rows: shown?.rows ?? band.rows,
    brackets: [...(own ? [] : band.brackets), ...(shown?.brackets ?? [])],
    links: [...(own ? [] : band.links), ...(shown?.links ?? [])],
    values: shown?.values ?? {},
    lit: shown?.lit ?? [],
  };
}

/**
 * Where each cell of each band is drawn: after the cell before it, or at its own `at`. A cell larger than a line of a
 * band that wraps (`perRow`) is drawn a line long, unless the example gives values to its units.
 */
export function placeCells(band: PageBand, shown: ShownBand): Placed[][] {
  const { values } = shown;
  return shown.rows.map((row, rowIndex) => {
    let at = 0;
    return row.cells.map((cell, index) => {
      const valued = (values[cellKey({ row: rowIndex, cell: index })] ?? []).length > 0;
      const size = cell.size ?? textUnits;
      const shrunk = band.perRow !== undefined && size > band.perRow && !valued;
      const start = round(cell.at ?? at);
      const end = round(start + (shrunk ? (band.perRow ?? size) : size));
      at = end;
      return { start, end, shrunk };
    });
  });
}

/** A part of a run within one line: the line and where the part starts and ends within it. */
export interface LinePart {
  line: number;
  from: number;
  to: number;
}

/** Cuts the run [start, end) at the ends of lines `width` long; a run of no length stays one part. */
export function cut(start: number, end: number, width: number): LinePart[] {
  if (start === end) {
    const line = Math.max(0, Math.ceil(round(start / width)) - 1);
    return [{ line, from: round(start - line * width), to: round(end - line * width) }];
  }
  const parts: LinePart[] = [];
  for (let at = start; at < end;) {
    const line = Math.floor(round(at / width));
    const to = Math.min(end, (line + 1) * width);
    parts.push({ line, from: round(at - line * width), to: round(to - line * width) });
    at = to;
  }
  return parts;
}

/** A lane (from 0) for each run, so that the runs of a lane do not overlap; the runs are taken in their order. */
export function lanes(runs: { from: number; to: number }[]): number[] {
  const ends: number[] = [];
  return runs.map((run) => {
    const free = ends.findIndex((end) => end <= run.from);
    const lane = free === -1 ? ends.length : free;
    ends[lane] = run.to;
    return lane;
  });
}
