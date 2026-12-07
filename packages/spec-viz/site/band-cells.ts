import type { BandBracketSource, BandRowSource } from "../extract/band-model.ts";
import type { ByteTable } from "../extract/byte-tables.ts";

/** A cell of a band as the page draws it. */
export interface PageBandCell {
  name: string;
  /** The size in units; left out for a size that is not a number (`可変`), drawn as wide as a few units. */
  size?: number;
  /** The size as the specification or the model writes it. */
  sizeText: string;
  /** Where the field starts, as its byte table writes it. */
  offset?: string;
  /** The index of its kind among the band's kinds. */
  kind?: number;
  pale: boolean;
  dashed: boolean;
  repeat: boolean;
  /** The unit it starts at, when not where the cell before it ends. */
  at?: number;
  /** What the cell is (Markdown), shown on hover and focus. */
  text?: string;
}

export interface PageBandRow {
  name?: string;
  cells: PageBandCell[];
  result?: string;
}

/** A cell by the index of its band and its index in the band. */
export interface CellRef {
  row: number;
  cell: number;
}

/** The key of a cell's values in an example. */
export const cellKey = ({ row, cell }: CellRef) => `${row} ${cell}`;

/** A mark over or under the band `row`: from a cell to a cell (`cells`, their indexes), or between two positions in units. */
export interface PageBandBracket {
  row: number;
  cells?: [number, number];
  at?: [number, number];
  side: "above" | "below";
  style: "bracket" | "fill" | "label";
  label: string;
}

/** What the bands of a model draw before its examples put their values on them. */
export interface BandFrame {
  rows: PageBandRow[];
  /** Resolves `<cell>`, or `<band> > <cell>` for a cell whose name more than one band has. */
  find: (reference: string) => CellRef | string;
  errors: string[];
}

/**
 * The bands `sources` of a model, with the cells of a byte table read from `tables` (its fields' meanings from
 * `meanings`) and the kinds of cells found among the model's `kinds`.
 */
export function bandFrame(
  sources: BandRowSource[],
  kinds: string[],
  tables: ByteTable[],
  meanings: Record<string, Record<string, string>>,
): BandFrame {
  const errors: string[] = [];
  const rows = sources.map((row, index): PageBandRow => {
    const head = row.name === undefined ? {} : { name: row.name };
    const tail = row.result === undefined ? {} : { result: row.result };
    if (row.table !== undefined) {
      const table = tables.find((candidate) => candidate.id === row.table);
      if (!table) errors.push(`rows ${index}: ${row.table} is not a byte table of the module`);
      const cells = (table?.fields ?? []).map((field) => ({
        name: field.name,
        ...(/^\d+$/.test(field.size) ? { size: Number(field.size) } : {}),
        sizeText: field.size,
        ...(field.offset === undefined ? {} : { offset: field.offset }),
        pale: false,
        dashed: false,
        repeat: false,
        text: meanings[table?.id ?? ""]?.[field.name] ?? field.meaning,
      }));
      return { ...head, cells, ...tail };
    }
    const cells = (row.cells ?? []).map((cell) => {
      const kind = cell.kind === undefined ? -1 : kinds.indexOf(cell.kind);
      if (cell.kind !== undefined && kind === -1) errors.push(`rows ${index}: ${cell.kind} is not a kind`);
      return {
        name: cell.name,
        ...(typeof cell.size === "number" ? { size: cell.size } : {}),
        sizeText: String(cell.size),
        ...(kind === -1 ? {} : { kind }),
        pale: cell.pale ?? false,
        dashed: cell.dashed ?? false,
        repeat: cell.repeat ?? false,
        ...(cell.at === undefined ? {} : { at: cell.at }),
        ...(cell.text === undefined ? {} : { text: cell.text }),
      };
    });
    return { ...head, cells, ...tail };
  });
  rows.forEach((row, index) => {
    const names = row.cells.map((cell) => cell.name);
    const twice = names.find((name, at) => names.indexOf(name) !== at);
    if (twice !== undefined) errors.push(`rows ${index}: the cell ${twice} is in the band twice`);
  });
  const named = sources.map((row) => row.name);
  const find = (reference: string): CellRef | string => {
    const split = reference.split(" > ");
    const rowName = split.length === 2 ? split[0] : undefined;
    const name = split.length === 2 ? (split[1] ?? "") : reference;
    const row = rowName === undefined ? -1 : named.indexOf(rowName);
    if (rowName !== undefined && row === -1) return `${reference}: ${rowName} is not a band`;
    const found = rows.flatMap((candidate, at) =>
      row !== -1 && at !== row
        ? []
        : candidate.cells.flatMap((cell, index) => (cell.name === name ? [{ row: at, cell: index }] : [])),
    );
    if (found.length === 1 && found[0]) return found[0];
    return `${reference}: ${found.length === 0 ? "no cell" : "more than one cell"} of that name`;
  };
  return { rows, find, errors };
}

/** The bracket with its cells or its band found; a string saying why when they are not. */
export function pageBracket(
  bracket: BandBracketSource,
  find: BandFrame["find"],
  rows: string[],
): PageBandBracket | string {
  const { side, style, label } = bracket;
  if (bracket.at) {
    const row = rows.indexOf(bracket.row ?? "");
    if (row === -1) return `${bracket.row ?? ""} is not a band`;
    const [from, to] = bracket.at;
    return from > to ? `${label}: ${from} is after ${to}` : { row, at: [from, to], side, style, label };
  }
  const from = find(bracket.from ?? "");
  const to = find(bracket.to ?? bracket.from ?? "");
  if (typeof from === "string") return from;
  if (typeof to === "string") return to;
  if (from.row !== to.row) return `${label}: its cells are in two bands`;
  if (from.cell > to.cell) return `${label}: ${bracket.from ?? ""} is after ${bracket.to ?? ""}`;
  return { row: from.row, cells: [from.cell, to.cell], side, style, label };
}
