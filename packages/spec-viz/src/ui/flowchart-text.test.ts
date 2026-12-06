import { describe, expect, it } from "vite-plus/test";
import type { UiTexts } from "../../site/ui-texts.ts";
import type { TextGroup } from "./diagram-text.ts";
import { flowchartText } from "./flowchart-text.ts";

const words: UiTexts["flowchart"] = {
  steps: "手順",
  arrows: "矢印",
  arrow: "{from} から {to} へ",
  labelled: "{from} から {to} へ ({label})",
};

describe("flowchartText", () => {
  it("lists the steps in the order written, and reads each arrow by the steps it joins and its label", () => {
    // GIVEN: input
    const vertices = [
      { id: "A", label: "受け取る" },
      { id: "B", label: "認証<br>済みか" },
    ];
    const arrows = [
      { id: "L_A_B_0", from: "A", to: "B" },
      { id: "L_B_A_0", from: "B", to: "A", label: "いいえ" },
    ];

    // GIVEN: output(TextGroup[])
    const expected: TextGroup[] = [
      {
        heading: "手順",
        items: [
          { key: "A", text: "受け取る", children: [] },
          { key: "B", text: "認証 済みか", children: [] },
        ],
      },
      {
        heading: "矢印",
        items: [
          { key: "L_A_B_0", text: "受け取る から 認証 済みか へ", children: [] },
          { key: "L_B_A_0", text: "認証 済みか から 受け取る へ (いいえ)", children: [] },
        ],
      },
    ];

    // WHEN
    const result = flowchartText(vertices, arrows, words);

    // THEN
    expect(result).toEqual(expected);
  });
});
