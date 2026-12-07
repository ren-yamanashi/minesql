import { describe, expect, it } from "vite-plus/test";
import { parse } from "yaml";
import { parseBandModel } from "./band-model.ts";

const read = (yaml: string) => parseBandModel(parse(yaml), "m");

describe("parseBandModel", () => {
  it("reads the bands, the kinds in their order, the marks, the links, the examples and the items shown above", () => {
    // GIVEN
    const yaml = [
      "unit: byte",
      "perRow: 16",
      "edges: true",
      "rows:",
      "  - table: m/a.md#1",
      "  - name: 下",
      "    chain: true",
      "    result: 結果",
      "    cells:",
      "      - { name: x, size: 2, kind: k2, pale: true, at: 3, text: 説明 }",
      "      - { name: y, size: 可変, dashed: true, repeat: true }",
      "      - { name: z }",
      "kinds:",
      "  k1: { name: 一, mark: A }",
      "  k2: { name: 二 }",
      "brackets:",
      "  - { from: x, to: z, label: 区間 }",
      "  - { row: 下, at: [0.5, 1], side: below, style: fill, label: 塗る }",
      "links:",
      "  - { from: x, to: y }",
      "examples:",
      "  - name: 例 1",
      "    values:",
      "      - { cells: [x, y], item: 値は, code: 2, split: ' ' }",
      "    lit: [z]",
      "    result: 合計",
      "  - name: 例 2",
      "    rows:",
      "      - cells: [{ name: w }]",
      "above: [仮定]",
    ].join("\n");

    // WHEN
    const result = read(yaml);

    // THEN
    expect(result).toEqual({
      unit: "byte",
      perRow: 16,
      edges: true,
      rows: [
        { table: "m/a.md#1" },
        {
          name: "下",
          result: "結果",
          chain: true,
          cells: [
            { name: "x", size: 2, kind: "k2", text: "説明", pale: true, at: 3 },
            { name: "y", size: "可変", dashed: true, repeat: true },
            { name: "z", size: 1 },
          ],
        },
      ],
      kinds: [
        { key: "k1", name: "一", mark: "A" },
        { key: "k2", name: "二" },
      ],
      brackets: [
        { from: "x", to: "z", side: "above", style: "bracket", label: "区間" },
        { row: "下", at: [0.5, 1], side: "below", style: "fill", label: "塗る" },
      ],
      links: [{ from: "x", to: "y" }],
      examples: [
        {
          name: "例 1",
          result: "合計",
          values: [{ cells: ["x", "y"], item: "値は", code: 2, split: " " }],
          lit: ["z"],
          brackets: [],
          links: [],
        },
        { name: "例 2", rows: [{ cells: [{ name: "w", size: 1 }] }], values: [], lit: [], brackets: [], links: [] },
      ],
      above: ["仮定"],
    });
  });

  it("gives a model without examples one example with nothing on it", () => {
    // WHEN
    const result = read("unit: item\nrows:\n  - cells: [{ name: a }]");

    // THEN
    expect(result.examples).toEqual([{ values: [], lit: [], brackets: [], links: [] }]);
    expect(result.edges).toBe(false);
  });

  it("throws for a unit, a band, a mark and examples it cannot read", () => {
    // WHEN
    // THEN
    expect(() => read("unit: word\nrows: []")).toThrow("m unit: not one of byte, bit, char, page, fraction, item");
    expect(() => read("unit: byte\nrows: []")).toThrow("m rows: an example has no band");
    expect(() => read("unit: byte\nrows:\n  - { table: t, cells: [] }")).toThrow("give either table or cells");
    expect(() => read("unit: byte\nrows:\n  - cells: [{ name: a }]\nbrackets:\n  - { label: x }")).toThrow(
      "give either from or at",
    );
    expect(() => read("unit: byte\nrows:\n  - cells: [{ name: a }]\nbrackets:\n  - { at: [0, 1], label: x }")).toThrow(
      "at needs the row",
    );
    expect(() =>
      read("unit: byte\nrows:\n  - cells: [{ name: a }]\nbrackets:\n  - { from: a, style: wave, label: x }"),
    ).toThrow("not bracket, fill or label");
    expect(() =>
      read("unit: byte\nrows:\n  - cells: [{ name: a }]\nexamples:\n  - { lit: [a] }\n  - { lit: [a] }"),
    ).toThrow("m examples: more than one, each needs a name");
    expect(() =>
      read("unit: byte\nrows:\n  - cells: [{ name: a }]\nexamples:\n  - values: [{ cells: [a], item: x, code: 0 }]"),
    ).toThrow("code: not 1 or more");
    expect(() => read("unit: byte\nperRow: 0\nrows:\n  - cells: [{ name: a }]")).toThrow("m perRow: not 1 or more");
  });
});
