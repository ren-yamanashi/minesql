import { describe, expect, it } from "vite-plus/test";
import type { LayoutField } from "../../site/layouts.ts";
import { bandPieces, bytesPerRow, oneRow, type Piece, textColumns } from "./pieces.ts";

const field = (name: string, size: string): LayoutField => ({
  name,
  size,
  ...(/^\d+$/.test(size) ? { bytes: Number(size) } : {}),
  meaning: "",
});

const piece = (from: LayoutField, place: Pick<Piece, "row" | "column" | "columns">, marks: Partial<Piece> = {}) => ({
  field: from,
  ...place,
  continues: false,
  continued: false,
  shrunk: false,
  ...marks,
});

describe("bandPieces", () => {
  it("lays out fields one column per byte, wrapping to the next row at the end of a row", () => {
    // GIVEN: input(LayoutField[])
    const [a, b, c] = [field("a", "4"), field("b", "12"), field("c", "2")];
    const fields = [a, b, c];

    // GIVEN: output(Piece[])
    const expected: Piece[] = [
      piece(a, { row: 0, column: 0, columns: 4 }),
      piece(b, { row: 0, column: 4, columns: 12 }),
      piece(c, { row: 1, column: 0, columns: 2 }),
    ];

    // WHEN
    const result = bandPieces(fields);

    // THEN
    expect(result).toEqual(expected);
  });

  it("cuts a field crossing rows at the end of the row, and puts the rest at the start of the next row", () => {
    // GIVEN: input(LayoutField[])
    const [a, b] = [field("a", "12"), field("b", "8")];
    const fields = [a, b];

    // GIVEN: output(Piece[])
    const expected: Piece[] = [
      piece(a, { row: 0, column: 0, columns: 12 }),
      piece(b, { row: 0, column: 12, columns: 4 }, { continues: true }),
      piece(b, { row: 1, column: 0, columns: 4 }, { continued: true }),
    ];

    // WHEN
    const result = bandPieces(fields);

    // THEN
    expect(result).toEqual(expected);
  });

  it("shortens a field larger than a row to a row, and does not shorten a field of exactly one row", () => {
    // GIVEN: input(LayoutField[])
    const [large, row] = [field("データ部", "496"), field("リスト", String(bytesPerRow))];
    const fields = [large, row];

    // GIVEN: output(Piece[])
    const expected: Piece[] = [
      piece(large, { row: 0, column: 0, columns: bytesPerRow }, { shrunk: true }),
      piece(row, { row: 1, column: 0, columns: bytesPerRow }),
    ];

    // WHEN
    const result = bandPieces(fields);

    // THEN
    expect(result).toEqual(expected);
  });

  it("gives a field whose size is not a number a fixed number of columns", () => {
    // GIVEN: input(LayoutField[])
    const [type, varying] = [field("型", "1"), field("番号", "可変長")];
    const fields = [type, varying];

    // WHEN
    const result = bandPieces(fields);

    // THEN
    expect(result[1]).toEqual(piece(varying, { row: 0, column: 1, columns: textColumns }));
  });

  it("gives fields of the same byte count the same number of columns in every band", () => {
    // GIVEN: input(LayoutField[][])
    const bands = [[field("a", "4")], [field("可変", "可変"), field("a", "4")], [field("大", "100"), field("a", "4")]];

    // WHEN
    const result = bands.map((band) => bandPieces(band).filter((at) => at.field.name === "a"));

    // THEN
    for (const pieces of result) expect(pieces.map((at) => at.columns)).toEqual([4]);
  });
});

describe("bandPieces (with the bytes per row given)", () => {
  it("lays out rows of the given bytes", () => {
    // GIVEN: input(LayoutField[])
    const [a, b] = [field("a", "4"), field("b", "1")];

    // WHEN
    const result = bandPieces([a, b], 5);

    // THEN
    expect(result).toEqual([piece(a, { row: 0, column: 0, columns: 4 }), piece(b, { row: 0, column: 4, columns: 1 })]);
  });
});

describe("oneRow", () => {
  it("returns the number of columns that fits the fields in one row, not more than bytesPerRow", () => {
    // GIVEN: input(LayoutField[])
    const frame = [field("length", "4"), field("type", "1"), field("payload", "可変")];
    const wide = [field("a", "12"), field("b", "12")];

    // WHEN
    const result = [oneRow(frame), oneRow(wide)];

    // THEN
    expect(result).toEqual([4 + 1 + textColumns, bytesPerRow]);
  });
});
