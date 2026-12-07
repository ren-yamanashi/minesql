import { type CellRef, cellKey } from "../../site/band-cells.ts";
import { shownBand } from "../../site/band-places.ts";
import type { PageBand } from "../../site/bands.ts";
import { fill, type UiTexts } from "../../site/ui-texts.ts";
import type { TextGroup, TextItem } from "../ui/diagram-text.ts";

const plain = (text: string) => text.replaceAll("`", "");

/**
 * What the bands show with the example `example` on them, as lists a screen reader reads: each band with its cells
 * (name, kind, size, values and how the cell is drawn), then the marks over and under the cells, then the lines
 * between cells.
 */
export function bandText(band: PageBand, example: number, words: UiTexts["bands"]): TextGroup[] {
  const shown = shownBand(band, example);
  const lit = new Set(shown.lit.map(cellKey));
  const nameOf = ({ row, cell }: CellRef) => plain(shown.rows[row]?.cells[cell]?.name ?? "");
  const rows: TextItem[] = shown.rows.map((row, rowIndex) => ({
    key: `row ${rowIndex}`,
    text: fill(words.row, { name: plain(row.name ?? String(rowIndex + 1)) }),
    children: row.cells.map((cell, index) => {
      const ref = { row: rowIndex, cell: index };
      const values = shown.values[cellKey(ref)] ?? [];
      const kind = cell.kind === undefined ? undefined : band.kinds[cell.kind]?.name;
      const parts = [
        fill(words.cell, { name: plain(cell.name) }),
        ...(kind === undefined ? [] : [plain(kind)]),
        ...(band.unit === "item" ? [] : [fill(words.size, { size: cell.sizeText })]),
        ...(values.length > 0 ? [fill(words.values, { values: plain(values.join(" ")) })] : []),
        ...(cell.pale ? [words.pale] : []),
        ...(cell.dashed ? [words.dashed] : []),
        ...(cell.repeat ? [words.repeat] : []),
        ...(lit.has(cellKey(ref)) ? [words.lit] : []),
      ];
      return { key: cellKey(ref), text: parts.join(", "), children: [] };
    }),
  }));
  const marks = shown.brackets.map((bracket, index) => {
    const [from, to] = bracket.cells
      ? bracket.cells.map((cell) => nameOf({ row: bracket.row, cell }))
      : (bracket.at ?? [0, 0]).map(String);
    return {
      key: `mark ${index}`,
      text: fill(words.mark, { label: plain(bracket.label), from: from ?? "", to: to ?? "" }),
      children: [],
    };
  });
  const links = shown.links.map((link, index) => ({
    key: `link ${index}`,
    text: fill(words.link, { from: nameOf(link.from), to: nameOf(link.to) }),
    children: [],
  }));
  return [
    { heading: words.rows, items: rows },
    { heading: words.marks, items: marks },
    { heading: words.links, items: links },
  ];
}
