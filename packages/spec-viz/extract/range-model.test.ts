import { describe, expect, it } from "vite-plus/test";
import { parseRangeModel, spanLabel } from "./range-model.ts";

const yaml = (lines: string[]) => lines.join("\n");

describe("parseRangeModel", () => {
  it("reads the line, the rows with their boxes, bars and points, and the brackets", () => {
    // GIVEN
    const source = yaml([
      "ranges:",
      "  axis: バイトの並び",
      "  length: 20",
      "  rows:",
      "    - name: フレーム",
      "      spans:",
      "        - { from: 0, to: 10, name: フレーム 1, text: メッセージ 1 個 }",
      "        - { from: 10, to: 20 }",
      "    - name: 点",
      "      apart: true",
      "      spans: [{ at: 0 }, { at: 20 }]",
      "  brackets:",
      "    - { over: フレーム 1, label: 分かれて届く }",
    ]);

    // WHEN
    const result = parseRangeModel(source, "m");

    // THEN
    expect(result).toEqual({
      axis: "バイトの並び",
      length: 20,
      rows: [
        {
          name: "フレーム",
          apart: false,
          spans: [
            { from: 0, to: 10, name: "フレーム 1", text: "メッセージ 1 個" },
            { from: 10, to: 20 },
          ],
        },
        { name: "点", apart: true, spans: [{ at: 0 }, { at: 20 }] },
      ],
      brackets: [{ over: "フレーム 1", label: "分かれて届く" }],
    });
  });

  it("reads a model without brackets as one with none", () => {
    // GIVEN
    const source = yaml(["ranges:", "  axis: 値", "  length: 4", "  rows:", "    - { name: a, spans: [{ at: 2 }] }"]);

    // WHEN
    const result = parseRangeModel(source, "m");

    // THEN
    expect(result.brackets).toEqual([]);
  });

  it("lists every mismatch of the places, the names, the rows and the brackets", () => {
    // GIVEN
    const source = yaml([
      "ranges:",
      "  axis: 値",
      "  length: 10",
      "  rows:",
      "    - name: a",
      "      apart: true",
      "      spans:",
      "        - { from: 0, to: 6, name: x }",
      "        - { from: 4, to: 12, name: x }",
      "        - { at: 5 }",
      "    - name: a",
      "      spans: [{ from: 3, to: 3 }, { at: 1 }, { at: 1 }, { at: -1 }]",
      "  brackets:",
      "    - { over: y, label: 語 }",
    ]);

    // WHEN
    const read = () => parseRangeModel(source, "m");

    // THEN
    expect(read).toThrow(
      [
        "m a: x is off the line (0 to 10)",
        "m a: x and x overlap",
        "m a: x and the point at 5 overlap",
        "m a: x and the point at 5 overlap",
        "m a: the range from 3 to 3 does not end after it starts",
        "m a: the point at -1 is off the line (0 to 10)",
        "m a: the point at 1 and the point at 1 overlap",
        "m rows: a is named twice",
        "m spans: x is named twice",
        "m rows: the first row cannot be set apart",
        "m brackets: y is not the name of a range",
      ].join("\n"),
    );
  });

  it.each([
    ["a length that is not a whole number above 0", ["  length: 0"], "m length: not a whole number above 0"],
    [
      "a place that is not a whole number",
      ["  length: 4", "  rows: [{ name: a, spans: [{ at: 1.5 }] }]"],
      "at: not a whole number",
    ],
    ["a key it does not know", ["  length: 4", "  scale: 2"], "m ranges: unknown keys scale"],
    [
      "a row without spans",
      ["  length: 4", "  rows: [{ name: a, spans: [] }]"],
      "m rows 0 spans: not a list with an entry",
    ],
    [
      "a point with other keys",
      ["  length: 4", "  rows: [{ name: a, spans: [{ at: 1, name: p }] }]"],
      "unknown keys name",
    ],
    [
      "an apart that is not true or false",
      ["  length: 4", "  rows: [{ name: a, apart: yes, spans: [{ at: 1 }] }]"],
      "apart: not true or false",
    ],
  ])("throws on %s", (_, lines, error) => {
    // GIVEN
    const source = yaml(["ranges:", "  axis: 値", ...lines]);

    // WHEN
    const read = () => parseRangeModel(source, "m");

    // THEN
    expect(read).toThrow(error);
  });
});

describe("spanLabel", () => {
  it("names a span by its name, by its ends, or by its place", () => {
    // GIVEN
    const spans = [{ from: 0, to: 2, name: "x" }, { from: 0, to: 2 }, { at: 3 }];

    // WHEN
    const labels = spans.map(spanLabel);

    // THEN
    expect(labels).toEqual(["x", "the range from 0 to 2", "the point at 3"]);
  });
});
