import { describe, expect, it } from "vite-plus/test";
import type { StackScenarios } from "../../extract/scenarios.ts";
import type { UiTexts } from "../../site/ui-texts.ts";
import { plain, stateText, stepAnnouncement } from "./scenario-text.ts";

const words = {
  announce: "{status}: {action}",
  result: "{text}. Result: {result}",
  state: "{text}. {state}",
  stack: "Stack from {top} to {bottom}",
  blocks: "{stack}: {blocks}",
  block: "{label} {status}",
} as UiTexts["scenarios"];
const set: StackScenarios = {
  draw: "stack",
  words: {
    top: "内側",
    bottom: "外側",
    empty: "ブロックはない",
    pushed: "積んだ",
    popped: "取り出した",
    marked: "失敗状態",
  },
  scenarios: [
    {
      name: "入れ子",
      start: [],
      steps: [
        { action: "`Expect.Open`", result: "`Ok`", state: [{ label: "`no_error`", status: "失敗状態でない" }] },
        { action: "`Expect.Open`", state: [{ label: "`no_error`", status: "失敗状態" }, { status: "失敗状態" }] },
      ],
    },
  ],
};

describe("plain", () => {
  it("drops the backticks of code spans", () => {
    // WHEN
    const result = plain("`Error` (事前判定)");

    // THEN
    expect(result).toBe("Error (事前判定)");
  });
});

describe("stateText", () => {
  it("reads a stack from the top, a block without a label by its status, and an empty stack by its word", () => {
    // WHEN
    const result = [stateText(set, set.scenarios[0]?.steps[1]?.state ?? [], words), stateText(set, [], words)];

    // THEN
    expect(result).toEqual([
      "Stack from 内側 to 外側: 失敗状態, no_error 失敗状態",
      "Stack from 内側 to 外側: ブロックはない",
    ]);
  });
});

describe("stepAnnouncement", () => {
  it("says where it stands, the step, what comes back and the state after it", () => {
    // WHEN
    const result = stepAnnouncement(set, 0, 1, "Step 1 of 2", words);

    // THEN
    expect(result).toBe("Step 1 of 2: Expect.Open. Result: Ok. Stack from 内側 to 外側: no_error 失敗状態でない");
  });

  it("leaves out what comes back for a step without it, and says only the status before the first step", () => {
    // WHEN
    const result = [stepAnnouncement(set, 0, 2, "End", words), stepAnnouncement(set, 0, 0, "", words)];

    // THEN
    expect(result).toEqual(["End: Expect.Open. Stack from 内側 to 外側: 失敗状態, no_error 失敗状態", ""]);
  });
});
