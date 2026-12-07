import { type CellRef, cellKey, type PageBandBracket, type PageBandCell } from "./band-cells.ts";
import { cut, lanes, placeCells, round, shownBand } from "./band-places.ts";
import type { PageBand, PageBandLink } from "./bands.ts";

/** A run of a grid's columns: from a column line to a column line (from 0). */
export type Span = [number, number];

/** A part of a cell within one line of the bands. */
export interface CellPiece {
  type: "cell";
  row: number;
  span: Span;
  ref: CellRef;
  cell: PageBandCell;
  /** The values of the units of the piece, or the value of the cell for a band of fractions. */
  values: string[];
  /** The first piece of the cell, which writes its name. */
  first: boolean;
  /** The cell goes on in the next line / goes on from the line before. */
  continues: boolean;
  continued: boolean;
  /** The cell is larger than a line and has no values, drawn a line long. */
  shrunk: boolean;
  lit: boolean;
}

/** A part of a bracket within one line, the `first` writing its label. */
export interface BracketPiece {
  type: "bracket";
  row: number;
  span: Span;
  bracket: PageBandBracket;
  first: boolean;
}

/**
 * Lines across a lane, in units of a line (`width`): from the middle of a cell above to the middle of a cell below, or
 * arcs between the middles of two cells of the band above it (`arcs`).
 */
export interface LinkLane {
  type: "links";
  row: number;
  span: Span;
  width: number;
  lines: { from: number; to: number }[];
  arcs: boolean;
}

/** An item of the grid: its grid row (from 0) and the column lines it spans. */
export type BandItem =
  | CellPiece
  | BracketPiece
  | LinkLane
  | { type: "name" | "result"; row: number; span: Span; text: string }
  | { type: "edge"; row: number; span: Span; text: string; end: boolean }
  | { type: "gap"; row: number; span: Span };

/** The bands of a diagram laid on a grid. */
export interface BandGrid {
  /** The widths of the columns of the units, in units. */
  columns: number[];
  /** Whether a column after the units holds the bands' results. */
  results: boolean;
  items: BandItem[];
  /** The links between cells that are on no line together, which cannot be drawn. */
  errors: string[];
}

/**
 * Lays out the bands with the example `example` on them. Each line holds, for each band in order: its name (on the
 * first line), the lanes of its brackets above (the lane nearest the cells last), the positions of its edges, its
 * cells, the lanes of its brackets below, the arcs between its cells, and the lines to the band below.
 */
export function bandGrid(band: PageBand, example = 0): BandGrid {
  const shown = shownBand(band, example);
  const placed = placeCells(band, shown);
  const lastEnd = Math.max(0, ...placed.flatMap((row) => row.map((cell) => cell.end)));
  const width = band.perRow ?? (lastEnd || 1);
  const lineCount = Math.max(1, Math.ceil(round(lastEnd / width)));
  const lit = new Set(shown.lit.map(cellKey));
  const brackets = shown.brackets.map((bracket) => {
    const cells = placed[bracket.row] ?? [];
    const [from, to] = bracket.cells
      ? [cells[bracket.cells[0]]?.start ?? 0, cells[bracket.cells[1]]?.end ?? 0]
      : (bracket.at ?? [0, 0]);
    return { bracket, parts: cut(from, to, width) };
  });
  const middle = ({ row, cell }: CellRef, line: number) => {
    const at = placed[row]?.[cell];
    const part = at ? cut(at.start, at.end, width).find((candidate) => candidate.line === line) : undefined;
    return part ? round((part.from + part.to) / 2) : undefined;
  };
  const lines = Array.from({ length: lineCount }, (_, line) => line);
  const errors = shown.links
    .filter(
      (link) => !lines.some((line) => middle(link.from, line) !== undefined && middle(link.to, line) !== undefined),
    )
    .map((link) => `the link from ${cellKey(link.from)} to ${cellKey(link.to)} joins cells on no line together`);
  const items: BandItem[] = [];
  let gridRow = 0;
  const lane = (add: (row: number) => void) => add(gridRow++);

  const bracketLanes = (line: number, row: number, side: "above" | "below") => {
    const runs = brackets.flatMap(({ bracket, parts }) =>
      bracket.row !== row || bracket.side !== side
        ? []
        : parts.flatMap((part, index) => (part.line === line ? [{ ...part, bracket, first: index === 0 }] : [])),
    );
    const assigned = lanes(runs);
    const count = Math.max(0, ...assigned.map((at) => at + 1));
    for (let index = 0; index < count; index++) {
      const at = side === "above" ? count - 1 - index : index;
      lane((gridLine) =>
        runs.forEach((run, which) => {
          if (assigned[which] !== at) return;
          const { bracket, first } = run;
          items.push({ type: "bracket", row: gridLine, span: [run.from, run.to], bracket, first });
        }),
      );
    }
  };

  const cellsLane = (line: number, rowIndex: number) => {
    const row = shown.rows[rowIndex];
    const cells = placed[rowIndex] ?? [];
    if (!row) return;
    if (band.edges) {
      lane((at) => {
        let real = 0;
        cells.forEach((place, index) => {
          const size = row.cells[index]?.size ?? 0;
          for (const part of cut(place.start, place.end, width)) {
            if (part.line !== line) continue;
            const span: Span = [part.from, part.to];
            items.push({ type: "edge", row: at, span, text: String(round(real)), end: false });
            if (index === cells.length - 1) {
              items.push({ type: "edge", row: at, span, text: String(round(real + size)), end: true });
            }
          }
          real += size;
        });
      });
    }
    lane((at) => {
      cells.forEach((place, index) => {
        const cell = row.cells[index];
        if (!cell) return;
        const ref = { row: rowIndex, cell: index };
        const values = shown.values[cellKey(ref)] ?? [];
        const parts = cut(place.start, place.end, width);
        parts.forEach((part, which) => {
          if (part.line !== line) return;
          const offset = round(part.from + line * width - place.start);
          const own =
            band.unit === "fraction" ? (which === 0 ? values : []) : values.slice(offset, offset + part.to - part.from);
          items.push({
            type: "cell",
            row: at,
            span: [part.from, part.to],
            ref,
            cell,
            values: own,
            first: which === 0,
            continues: which < parts.length - 1,
            continued: which > 0,
            shrunk: place.shrunk,
            lit: lit.has(cellKey(ref)),
          });
        });
      });
      const last = Math.max(0, ...cells.map((place) => cut(place.start, place.end, width).at(-1)?.line ?? 0));
      if (row.result !== undefined && line === last) {
        items.push({ type: "result", row: at, span: [0, 0], text: row.result });
      }
    });
  };

  const linkLane = (line: number, links: PageBandLink[], arcs: boolean) => {
    const drawn = links.flatMap((link) => {
      const [from, to] = [middle(link.from, line), middle(link.to, line)];
      if (from === undefined || to === undefined) return [];
      return [link.from.row <= link.to.row ? { from, to } : { from: to, to: from }];
    });
    if (drawn.length > 0)
      lane((row) => items.push({ type: "links", row, span: [0, width], width, lines: drawn, arcs }));
  };

  for (const line of lines) {
    if (line > 0) lane((row) => items.push({ type: "gap", row, span: [0, 0] }));
    shown.rows.forEach((row, index) => {
      const name = row.name;
      if (line === 0 && name !== undefined)
        lane((at) => items.push({ type: "name", row: at, span: [0, 0], text: name }));
      bracketLanes(line, index, "above");
      cellsLane(line, index);
      bracketLanes(line, index, "below");
      linkLane(
        line,
        shown.links.filter((link) => link.from.row === index && link.to.row === index),
        true,
      );
      const down = (link: PageBandLink) =>
        link.from.row !== link.to.row && Math.min(link.from.row, link.to.row) === index;
      linkLane(line, shown.links.filter(down), false);
    });
  }

  const edges = [...new Set([0, width, ...items.flatMap((item) => item.span)])].sort((a, b) => a - b);
  const column = (at: number) => edges.indexOf(at);
  for (const item of items) {
    if (item.type === "result") item.span = [edges.length - 1, edges.length];
    else if (item.type === "name" || item.type === "gap") item.span = [0, edges.length - 1];
    else item.span = [column(item.span[0]), column(item.span[1])];
  }
  const columns = edges.slice(1).map((at, index) => round(at - (edges[index] ?? 0)));
  return { columns, results: items.some((item) => item.type === "result"), items, errors };
}
