import { describe, expect, it } from "vite-plus/test";
import { bandOf, byteRange, offsetText, partsOf } from "./band";
import { layoutModel, type Field, type Layout } from "./layout-model";

const layoutOf = (fields: Field[], rest: Partial<Layout> = {}): Layout => ({
  of: "x",
  name: "配置",
  base: "起点",
  source: { section: "節", lines: [1] },
  fields,
  ...rest,
});

describe("bandOf", () => {
  it.each(Object.entries(layoutModel.layouts))("has one cell with a position for every field of %s", (_, layout) => {
    // GIVEN
    const names = layout.fields.map((field) => field.name);

    // WHEN
    const { cells } = bandOf(layout);

    // THEN
    expect(cells.map((cell) => cell.name).sort()).toEqual([...names].sort());
    expect(cells.every((cell) => cell.position !== "" && cell.size !== "")).toBe(true);
  });

  it.each(Object.entries(layoutModel.layouts))("has cells of %s that do not overlap", (_, layout) => {
    // GIVEN
    const { cells } = bandOf(layout);

    // WHEN
    const overlaps = cells.filter((cell, index) => {
      const next = cells[index + 1];
      if (cell.start === undefined || cell.bits === undefined || next?.start === undefined) return false;
      return cell.start + cell.bits > next.start;
    });

    // THEN
    expect(overlaps).toEqual([]);
  });

  it("tells the kinds of length apart", () => {
    // GIVEN
    const layout = layoutOf([
      { name: "a", at: { order: 1 }, size: 2, unit: "byte" },
      { name: "b", at: { order: 2 }, size: 0, unit: "byte" },
      { name: "c", at: { order: 3 }, size: "2 × n", unit: "byte" },
      { name: "d", at: { order: 4 }, unit: "byte" },
    ]);

    // WHEN
    const { cells } = bandOf(layout);

    // THEN
    expect(cells.map((cell) => cell.kind)).toEqual(["fixed", "empty", "variable", "unstated"]);
    expect(cells[2].size).toBe("2 × n バイト");
  });

  it("adds up lengths from the base and stops after a length that is not known", () => {
    // GIVEN
    const layout = layoutOf([
      { name: "a", at: { order: 1 }, size: 2, unit: "byte" },
      { name: "b", at: { order: 2 }, size: "可変", unit: "byte" },
      { name: "c", at: { order: 3 }, size: 1, unit: "byte" },
    ]);

    // WHEN
    const { cells } = bandOf(layout);

    // THEN
    expect(cells.map((cell) => cell.start)).toEqual([0, 16, undefined]);
  });

  it("puts the field nearest to the base last when the layout goes backward, and stops after a conditional field", () => {
    // GIVEN
    const layout = layoutOf(
      [
        { name: "a", at: { order: 1 }, size: 5, unit: "byte" },
        { name: "b", at: { order: 2 }, size: 1, unit: "byte", when: "条件" },
        { name: "c", at: { order: 3 }, size: 1, unit: "byte" },
      ],
      { direction: "backward" },
    );

    // WHEN
    const { cells } = bandOf(layout);

    // THEN
    expect(cells.map((cell) => [cell.name, cell.start])).toEqual([
      ["c", undefined],
      ["b", -48],
      ["a", -40],
    ]);
  });

  it("says that the order is not the order of addresses when a position is a sentence", () => {
    // GIVEN
    const layout = layoutOf([{ name: "a", at: "残りのビット", size: 1, unit: "bit" }]);

    // WHEN
    const band = bandOf(layout);

    // THEN
    expect(band.inAddressOrder).toBe(false);
  });
});

describe("partsOf", () => {
  it("puts ranges of bits in order from the top bit", () => {
    // GIVEN
    const field: Field = {
      name: "a",
      at: 0,
      size: 2,
      unit: "byte",
      parts: [
        { name: "low", bits: "下位 15" },
        { name: "top", bits: "最上位", value: 1 },
      ],
    };

    // WHEN
    const parts = partsOf(field);

    // THEN
    expect(parts.map((part) => [part.name, part.start, part.bits])).toEqual([
      ["top", 0, 1],
      ["low", 1, 15],
    ]);
  });
});

describe("byteRange", () => {
  it("covers every byte the bits touch", () => {
    // GIVEN
    const cell = { name: "a", kind: "fixed", start: -32, bits: 13, size: "", position: "" } as const;

    // WHEN
    const range = byteRange(cell);

    // THEN
    expect(range).toBe("−4 〜 −3");
  });
});

describe("offsetText", () => {
  it("adds the bits when the position is inside a byte", () => {
    // GIVEN
    const bits = -36;

    // WHEN
    const text = offsetText(bits);

    // THEN
    expect(text).toBe("−5 と 4 ビット");
  });
});
