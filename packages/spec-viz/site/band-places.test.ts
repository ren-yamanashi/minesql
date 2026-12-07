import { describe, expect, it } from "vite-plus/test";
import { bandCell, bandRow, pageBandOf } from "./band-fixture.test-helper.ts";
import { cut, lanes, placeCells, shownBand } from "./band-places.ts";

describe("placeCells", () => {
  it("places each cell after the one before it or at its own unit, a text size a few units wide", () => {
    // GIVEN
    const band = pageBandOf([{ cells: [bandCell("a", 2), bandCell("b", "可変"), bandCell("c", 1, { at: 9 })] }]);

    // WHEN
    const result = placeCells(band, shownBand(band, 0));

    // THEN
    expect(result).toEqual([
      [
        { start: 0, end: 2, shrunk: false },
        { start: 2, end: 6, shrunk: false },
        { start: 9, end: 10, shrunk: false },
      ],
    ]);
  });

  it("draws a cell larger than a line a line long, unless the example gives its units values", () => {
    // GIVEN
    const band = pageBandOf([{ cells: [bandCell("a", 20), bandCell("b", 20)] }], {
      perRow: 16,
      examples: [{ values: { "0 1": Array.from({ length: 20 }, () => "x") }, lit: [], brackets: [], links: [] }],
    });

    // WHEN
    const result = placeCells(band, shownBand(band, 0));

    // THEN
    expect(result).toEqual([
      [
        { start: 0, end: 16, shrunk: true },
        { start: 16, end: 36, shrunk: false },
      ],
    ]);
  });

  it("adds fractions without the error of adding them in floating point", () => {
    // GIVEN
    const band = pageBandOf([{ cells: [bandCell("1", 0.1), bandCell("2", 0.2), bandCell("3", 0.7)] }], {
      unit: "fraction",
    });

    // WHEN
    const result = placeCells(band, shownBand(band, 0))
      .flat()
      .map((place) => place.end);

    // THEN
    expect(result).toEqual([0.1, 0.3, 1]);
  });
});

describe("shownBand", () => {
  it("draws an example with bands of its own with them and its own marks only, any other with the band's and its own", () => {
    // GIVEN
    const mark = { row: 0, cells: [0, 0] as [number, number], side: "above" as const, style: "bracket" as const };
    const band = pageBandOf([bandRow(["a"])], {
      brackets: [{ ...mark, label: "帯の" }],
      examples: [
        { name: "1", values: {}, lit: [], brackets: [{ ...mark, label: "例 1 の" }], links: [] },
        {
          name: "2",
          rows: [bandRow(["b"])],
          values: {},
          lit: [],
          brackets: [{ ...mark, label: "例 2 の" }],
          links: [],
        },
      ],
    });

    // WHEN
    const [first, second] = [shownBand(band, 0), shownBand(band, 1)];

    // THEN
    expect(first.rows[0]?.cells[0]?.name).toBe("a");
    expect(first.brackets.map((bracket) => bracket.label)).toEqual(["帯の", "例 1 の"]);
    expect(second.rows[0]?.cells[0]?.name).toBe("b");
    expect(second.brackets.map((bracket) => bracket.label)).toEqual(["例 2 の"]);
  });
});

describe("cut", () => {
  it("cuts a run at the ends of lines, and keeps a run of no length at the end of the line it ends", () => {
    // WHEN
    // THEN
    expect(cut(7, 27, 16)).toEqual([
      { line: 0, from: 7, to: 16 },
      { line: 1, from: 0, to: 11 },
    ]);
    expect(cut(16, 16, 16)).toEqual([{ line: 0, from: 16, to: 16 }]);
    expect(cut(0.25, 0.5, 1)).toEqual([{ line: 0, from: 0.25, to: 0.5 }]);
  });
});

describe("lanes", () => {
  it("puts a run in the first lane whose runs end before it starts", () => {
    // WHEN
    const result = lanes([
      { from: 0, to: 4 },
      { from: 2, to: 6 },
      { from: 4, to: 8 },
      { from: 3, to: 3 },
    ]);

    // THEN
    expect(result).toEqual([0, 1, 0, 2]);
  });
});
