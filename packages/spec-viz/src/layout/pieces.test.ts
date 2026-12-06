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
  it("欄を 1 バイト 1 列で並べ、行の終わりで次の行へ折り返す", () => {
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

  it("行をまたぐ欄は行の終わりで切り、続きを次の行の先頭に置く", () => {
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

  it("1 行より大きい欄は 1 行の長さに縮め、1 行ちょうどの欄は縮めない", () => {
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

  it("大きさが数でない欄は決まった列数を取る", () => {
    // GIVEN: input(LayoutField[])
    const [type, varying] = [field("型", "1"), field("番号", "可変長")];
    const fields = [type, varying];

    // WHEN
    const result = bandPieces(fields);

    // THEN
    expect(result[1]).toEqual(piece(varying, { row: 0, column: 1, columns: textColumns }));
  });

  it("同じバイト数の欄は、どの帯でも同じ列数を取る", () => {
    // GIVEN: input(LayoutField[][])
    const bands = [[field("a", "4")], [field("可変", "可変"), field("a", "4")], [field("大", "100"), field("a", "4")]];

    // WHEN
    const result = bands.map((band) => bandPieces(band).filter((at) => at.field.name === "a"));

    // THEN
    for (const pieces of result) expect(pieces.map((at) => at.columns)).toEqual([4]);
  });
});

describe("bandPieces (1 行のバイト数を指定する)", () => {
  it("指定したバイト数の行で並べる", () => {
    // GIVEN: input(LayoutField[])
    const [a, b] = [field("a", "4"), field("b", "1")];

    // WHEN
    const result = bandPieces([a, b], 5);

    // THEN
    expect(result).toEqual([piece(a, { row: 0, column: 0, columns: 4 }), piece(b, { row: 0, column: 4, columns: 1 })]);
  });
});

describe("oneRow", () => {
  it("欄を 1 行に並べる列数を返し、bytesPerRow を超えない", () => {
    // GIVEN: input(LayoutField[])
    const frame = [field("length", "4"), field("type", "1"), field("payload", "可変")];
    const wide = [field("a", "12"), field("b", "12")];

    // WHEN
    const result = [oneRow(frame), oneRow(wide)];

    // THEN
    expect(result).toEqual([4 + 1 + textColumns, bytesPerRow]);
  });
});
