import type { LayoutField } from "../../site/layouts.ts";

/** The bytes of a row of every band: a byte is as wide in each band. */
export const bytesPerRow = 16;
/** The columns of a field whose size is a text (`可変`, a formula). */
export const textColumns = 4;

/** A part of a field within one row of its band. */
export interface Piece {
  field: LayoutField;
  row: number;
  /** The first column of the piece (0 to bytesPerRow - 1). */
  column: number;
  columns: number;
  /** The field goes on in the next row / goes on from the previous row. */
  continues: boolean;
  continued: boolean;
  /** The field is larger than a row, drawn a row long. */
  shrunk: boolean;
}

/**
 * The pieces of the fields laid one after another in rows of `perRow` columns, a column a byte. A field larger than
 * a row takes a row, and a field without a size in bytes takes textColumns. A field that does not fit in the rest of
 * its row is cut at the row's end and goes on in the next row.
 */
export function bandPieces(fields: LayoutField[], perRow = bytesPerRow): Piece[] {
  const pieces: Piece[] = [];
  let at = 0;
  for (const field of fields) {
    const shrunk = field.bytes !== undefined && field.bytes > perRow;
    let left = field.bytes === undefined ? textColumns : Math.min(field.bytes, perRow);
    let continued = false;
    while (left > 0) {
      const column = at % perRow;
      const columns = Math.min(left, perRow - column);
      left -= columns;
      pieces.push({
        field,
        row: Math.floor(at / perRow),
        column,
        columns,
        continues: left > 0,
        continued,
        shrunk,
      });
      at += columns;
      continued = true;
    }
  }
  return pieces;
}

/** The columns of the fields laid in one row (no more than bytesPerRow): a band of a page with no other band. */
export function oneRow(fields: LayoutField[]): number {
  const columns = fields.reduce(
    (sum, field) => sum + (field.bytes === undefined ? textColumns : Math.min(field.bytes, bytesPerRow)),
    0,
  );
  return Math.min(Math.max(columns, 1), bytesPerRow);
}
