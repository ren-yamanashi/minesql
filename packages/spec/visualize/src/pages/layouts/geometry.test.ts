import { describe, expect, it } from "vite-plus/test";
import { bandOf, type Cell } from "./band";
import { canFold, foldRows, rowBits, scaledSpans } from "./geometry";
import { layoutModel } from "./layout-model";

const fixed = (name: string, bits: number, start?: number): Cell => ({
  name,
  kind: "fixed",
  bits,
  start,
  size: "",
  position: "",
});
const variable: Cell = { name: "v", kind: "variable", size: "可変", position: "" };

describe("scaledSpans", () => {
  it("keeps the proportion of the cells that are wide enough, and gives the others the minimum", () => {
    // GIVEN
    const cells = [fixed("a", 1), fixed("b", 100), fixed("c", 200)];

    // WHEN
    const spans = scaledSpans(cells, 340, 40);

    // THEN
    expect(spans.map((span) => span.width)).toEqual([40, 100, 200]);
    expect(spans.map((span) => span.left)).toEqual([0, 40, 140]);
  });

  it("gives a cell of no known length the average width", () => {
    // GIVEN
    const cells = [variable, fixed("a", 8)];

    // WHEN
    const spans = scaledSpans(cells, 200, 40);

    // THEN
    expect(spans.map((span) => span.width)).toEqual([100, 100]);
  });

  it.each(Object.entries(layoutModel.layouts))("fills the width for %s", (_, layout) => {
    // GIVEN
    const { cells } = bandOf(layout);

    // WHEN
    const spans = scaledSpans(cells, 1000, 98);

    // THEN
    expect(spans.reduce((sum, span) => sum + span.width, 0)).toBeCloseTo(1000);
  });
});

describe("canFold", () => {
  it("does not fold when a length is not a number", () => {
    // GIVEN
    const cells = [fixed("a", 8, 0), variable];

    // WHEN
    const folds = canFold(cells);

    // THEN
    expect(folds).toBe(false);
  });

  it("does not fold over a gap", () => {
    // GIVEN
    const cells = [fixed("a", 8, 0), fixed("b", 8, 16)];

    // WHEN
    const folds = canFold(cells);

    // THEN
    expect(folds).toBe(false);
  });
});

describe("rowBits", () => {
  it("keeps the whole layout on one row while the shortest cell is wide enough", () => {
    // GIVEN
    const cells = [fixed("a", 4), fixed("b", 36)];

    // WHEN
    const bits = rowBits(cells, 1000, 90, 60);

    // THEN
    expect(bits).toBe(40);
  });

  it("folds at a power of two bytes otherwise", () => {
    // GIVEN
    const cells = [fixed("a", 16), fixed("b", 432)];

    // WHEN
    const bits = rowBits(cells, 1000, 90, 60);

    // THEN
    expect(bits).toBe(128);
  });
});

describe("foldRows", () => {
  it("splits a cell that goes over the end of a row", () => {
    // GIVEN
    const cells = [fixed("a", 8, 80), fixed("b", 16, 88)];

    // WHEN
    const rows = foldRows(cells, 16);

    // THEN
    expect(rows.map((row) => row.start)).toEqual([80, 96]);
    expect(rows.map((row) => row.pieces.map(({ cell, bits, first, last }) => [cell.name, bits, first, last]))).toEqual([
      [
        ["a", 8, true, true],
        ["b", 8, true, false],
      ],
      [["b", 8, false, true]],
    ]);
  });
});
