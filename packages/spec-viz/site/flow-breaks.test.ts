import { describe, expect, it } from "vite-plus/test";
import type { FlowGroup, ProcessFlow } from "../extract/process-flows.ts";
import { withBreaks } from "./flow-breaks.ts";

const source = [
  "flowchart TD",
  '    R["診断領域をリセットする"] --> P{"種別は暗黙の<br/>コミットを要するか"}',
  '    P -- "はい" --> RR["R を<br>読む"]',
  "    RR --> R",
].join("\n");

const flow: ProcessFlow = {
  id: "a.md#処理の流れ",
  at: 1,
  source,
  vertices: [],
  arrows: [],
};

const group = (flows: ProcessFlow[]): FlowGroup[] => [
  { flows, unread: [], sequences: [], unreadSequences: [], states: [], unreadStates: [] },
];

describe("withBreaks", () => {
  it("breaks the labels of the boxes where the texts say, in place of the source's own line breaks", () => {
    // GIVEN: input(breaks)
    const breaks = {
      "a.md#処理の流れ": { R: "診断領域を\nリセットする", P: "種別は\n暗黙のコミットを\n要するか", RR: "R を読む" },
    };

    // WHEN
    const result = withBreaks(group([flow]), breaks, "session")[0]?.flows[0]?.source;

    // THEN
    expect(result).toBe(
      [
        "flowchart TD",
        '    R["診断領域を<br/>リセットする"] --> P{"種別は<br/>暗黙のコミットを<br/>要するか"}',
        '    P -- "はい" --> RR["R を読む"]',
        "    RR --> R",
      ].join("\n"),
    );
  });

  it("leaves the flowcharts the texts do not name as they are", () => {
    // WHEN
    const result = withBreaks(group([flow]), undefined, "session")[0]?.flows[0];

    // THEN
    expect(result).toBe(flow);
  });

  it("fails on a flowchart not on the page, a box the source does not label, and words that are not the box's", () => {
    // GIVEN: input(breaks)
    const breaks = {
      "a.md#処理の流れ": { X: "なし", R: "診断領域を\nクリアする" },
      "b.md#処理の流れ": { R: "診断領域を\nリセットする" },
    };

    // WHEN
    const result = () => withBreaks(group([flow]), breaks, "session");

    // THEN
    expect(result).toThrow(
      [
        "the texts do not match the specification:",
        "session breaks: b.md#処理の流れ is not a flowchart of the specification on the page",
        "session breaks a.md#処理の流れ X: the flowchart does not label the box once",
        "session breaks a.md#処理の流れ R: 診断領域を / クリアする is not the label of the box with its lines broken",
      ].join("\n"),
    );
  });
});
