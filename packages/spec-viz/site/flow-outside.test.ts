import { describe, expect, it } from "vite-plus/test";
import type { FlowOwner } from "../extract/faded-boxes.ts";
import type { FlowGroup, ProcessFlow } from "../extract/process-flows.ts";
import { withFlowOutside } from "./flow-outside.ts";

const source = [
  "flowchart TD",
  '    A["SQL ステートメント (文字列)"]',
  '    subgraph parser ["SQL パーサー"]',
  '        L["字句解析"] --> S["SQL コマンドを作る"]',
  "    end",
  "    A --> L",
  '    S --> PR["プリペア"]',
  '    PR --> C["クライアント"]',
].join("\n");

const flow: ProcessFlow = { id: "a.md#処理の流れ", at: 1, source, vertices: [], arrows: [] };

const group = (flows: ProcessFlow[]): FlowGroup[] => [
  { flows, unread: [], sequences: [], unreadSequences: [], states: [], unreadStates: [] },
];

const owner: FlowOwner = { module: "parser", parts: [] };

describe("withFlowOutside", () => {
  it("draws faded the boxes of a flowchart of the specification the texts name, by their values", async () => {
    // GIVEN: input(flowOutside)
    const flowOutside = { "a.md#処理の流れ": { PR: "prepare", C: "external" } };

    // WHEN
    const result = await withFlowOutside(group([flow]), flowOutside, "parser", owner);

    // THEN
    expect(result[0]?.flows[0]?.faded).toEqual([
      { id: "PR", color: "m_prepare_faded" },
      { id: "C", color: "faded" },
    ]);
  });

  it("leaves the groups as they are when the texts name no flowchart", async () => {
    // GIVEN: input(FlowGroup[])
    const groups = group([flow]);

    // WHEN
    const result = await withFlowOutside(groups, undefined, "parser", owner);

    // THEN
    expect(result).toBe(groups);
  });

  it("lists a flowchart the page does not draw and a box that cannot be drawn faded", async () => {
    // GIVEN: input(flowOutside)
    const flowOutside = { "b.md#処理の流れ": { X: "executor" }, "a.md#処理の流れ": { L: "parser", Z: "prepare" } };

    // WHEN
    const result = withFlowOutside(group([flow]), flowOutside, "parser", owner);

    // THEN
    await expect(result).rejects.toThrow(
      [
        "the texts do not match the specification:",
        "parser flowOutside: b.md#処理の流れ is not a flowchart of the specification on the page",
        "parser flowOutside a.md#処理の流れ: L is of parser, the module of the page",
        "parser flowOutside a.md#処理の流れ: Z is no box or frame of the flowchart",
      ].join("\n"),
    );
  });
});
