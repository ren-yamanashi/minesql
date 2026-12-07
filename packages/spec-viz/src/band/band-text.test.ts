import { readFileSync } from "node:fs";
import { describe, expect, it } from "vite-plus/test";
import { bandCell, pageBandOf } from "../../site/band-fixture.test-helper.ts";
import { parseUiTexts } from "../../site/ui-texts.ts";
import { bandText } from "./band-text.ts";

const words = parseUiTexts(
  readFileSync(new URL("../../texts/ui/controls.yaml", import.meta.url), "utf8"),
  "controls.yaml",
).bands;

describe("bandText", () => {
  it("reads each band with its cells, then the marks and the lines, with the example's values and lit cells", () => {
    // GIVEN
    const band = pageBandOf(
      [
        {
          name: "`(a, b)` のインデックス",
          cells: [
            bandCell("`a`", 1, { kind: 0 }),
            bandCell("`b`", 1, { kind: 1, pale: true, dashed: true, repeat: true }),
          ],
        },
      ],
      {
        unit: "item",
        kinds: [{ name: "範囲" }, { name: "等値" }],
        brackets: [{ row: 0, cells: [0, 0], side: "above", style: "bracket", label: "区間: `a > 1`" }],
        links: [{ from: { row: 0, cell: 0 }, to: { row: 0, cell: 1 } }],
        examples: [{ values: { "0 0": ["`a > 1`"] }, lit: [{ row: 0, cell: 1 }], brackets: [], links: [] }],
      },
    );

    // WHEN
    const result = bandText(band, 0, words);

    // THEN
    expect(result.map((group) => [group.heading, group.items.map((item) => item.text)])).toEqual([
      ["Bands, from the top", ["Band (a, b) のインデックス"]],
      ["Marks", ["区間: a > 1: a to a"]],
      ["Lines between cells", ["a to b"]],
    ]);
    expect(result[0]?.items[0]?.children.map((item) => item.text)).toEqual([
      "a, 範囲, values a > 1",
      "b, 等値, drawn pale, drawn with a dashed edge, repeats, lit",
    ]);
  });

  it("writes the size of a cell of units, and numbers a band without a name", () => {
    // GIVEN
    const band = pageBandOf([{ cells: [bandCell("salt", 20)] }], {
      brackets: [{ row: 0, at: [0.5, 1], side: "below", style: "fill", label: "部分" }],
    });

    // WHEN
    const result = bandText(band, 0, words);

    // THEN
    expect(result[0]?.items[0]?.text).toBe("Band 1");
    expect(result[0]?.items[0]?.children[0]?.text).toBe("salt, size 20");
    expect(result[1]?.items[0]?.text).toBe("部分: 0.5 to 1");
  });
});
