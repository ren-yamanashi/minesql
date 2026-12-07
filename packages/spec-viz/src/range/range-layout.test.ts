import { describe, expect, it } from "vite-plus/test";
import type { PageRanges } from "../../site/ranges.ts";
import type { UiTexts } from "../../site/ui-texts.ts";
import { glued, labelPlace, pointPlace, rangeText, stretch } from "./range-layout.ts";

const words: UiTexts["ranges"] = {
  diagram: "Ranges",
  rows: "Rows along {axis} from 0 to {length}",
  box: "{name}: from {from} to {to}",
  bar: "From {from} to {to}",
  point: "A point at {at}",
  brackets: "Brackets",
  bracket: "Over {name}: {label}",
};

describe("stretch", () => {
  it("covers the columns of the whole numbers from the start to the end", () => {
    // WHEN
    const result = stretch(2, 7);

    // THEN
    expect(result).toEqual({ gridColumn: "3 / 8" });
  });
});

describe("glued", () => {
  it("keeps a number on one line with the words before and after it, and leaves the other spaces", () => {
    // WHEN
    const result = glued("protobuf メッセージ 1 個");

    // THEN
    expect(result).toBe("protobuf メッセージ 1 個");
  });
});

describe("pointPlace", () => {
  it("puts a point at its share of the line", () => {
    // WHEN
    const result = pointPlace(3, 12);

    // THEN
    expect(result).toEqual({ "--range-at": "25%" });
  });
});

describe("labelPlace", () => {
  it("runs the label from the bracket's start to the end of the line when the bracket's middle is in the first half", () => {
    // WHEN
    const result = labelPlace({ over: "f", from: 0, to: 10, label: "" }, 20);

    // THEN
    expect(result).toEqual({ gridColumn: "1 / 21", textAlign: "start" });
  });

  it("runs the label from the start of the line to the bracket's end when the bracket's middle is in the second half", () => {
    // WHEN
    const result = labelPlace({ over: "p", from: 6, to: 20, label: "" }, 20);

    // THEN
    expect(result).toEqual({ gridColumn: "1 / 21", textAlign: "end" });
  });
});

describe("rangeText", () => {
  it("reads the line, the rows with their boxes, bars and points, and the brackets, without the code marks", () => {
    // GIVEN
    const ranges: PageRanges = {
      id: "m/r.md",
      title: "",
      at: 0,
      from: [],
      axis: "`値`",
      length: 12,
      rows: [
        {
          name: "フレーム",
          apart: false,
          spans: [
            { from: 0, to: 10, name: "f1", text: "1 個" },
            { from: 10, to: 12 },
          ],
          above: [{ over: "f1", from: 0, to: 10, label: "分かれて届く" }],
          below: [],
        },
        { name: "`IN`", apart: true, spans: [{ at: 3 }], above: [], below: [] },
      ],
    };

    // WHEN
    const result = rangeText(ranges, words);

    // THEN
    expect(result).toEqual([
      {
        heading: "Rows along 値 from 0 to 12",
        items: [
          {
            key: "フレーム",
            text: "フレーム",
            children: [
              { key: "0", text: "f1, 1 個: from 0 to 10", children: [] },
              { key: "1", text: "From 10 to 12", children: [] },
            ],
          },
          { key: "`IN`", text: "IN", children: [{ key: "0", text: "A point at 3", children: [] }] },
        ],
      },
      { heading: "Brackets", items: [{ key: "f1 0", text: "Over f1: 分かれて届く", children: [] }] },
    ]);
  });
});
