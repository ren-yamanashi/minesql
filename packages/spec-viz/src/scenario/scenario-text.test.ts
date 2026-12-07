import { describe, expect, it } from "vite-plus/test";
import type { StackScenarios } from "../../extract/scenarios.ts";
import type { UiTexts } from "../../site/ui-texts.ts";
import {
  flushList,
  grantQueue,
  lockQueue,
  lruList,
  renamedTables,
  scenarioOf,
} from "../../extract/scenario-fixture.test-helper.ts";
import { countText, plain, stateText, stepAnnouncement } from "./scenario-text.ts";

const words = {
  announce: "{status}: {action}",
  result: "{text}. Result: {result}",
  state: "{text}. {state}",
  stack: "Stack from {top} to {bottom}",
  blocks: "{stack}: {blocks}",
  block: "{label} {status}",
  box: "{name} ({tags})",
  row: "{row}: {boxes}",
  list: "List from {head} to {tail}",
  items: "{list}: {items}",
  count: "{count} {unit}",
  value: "{name}: {value}",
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

  it("says the state of rows of boxes after the step", () => {
    // GIVEN
    const boxes = { draw: "boxes" as const, words: renamedTables.words, scenarios: [scenarioOf(renamedTables.states)] };

    // WHEN
    const result = stepAnnouncement(boxes, 0, 1, "Step 1 of 3", words);

    // THEN
    expect(result).toBe("Step 1 of 3: 手順 1. テーブル: tmp (元の名前 a), b (元の名前 b)");
  });
});

describe("stateText of rows of boxes", () => {
  const of = (form: typeof grantQueue) => ({ draw: "boxes" as const, words: form.words, scenarios: [] });

  it("reads each row by its name, each box with its tags, and an empty row by its word", () => {
    // WHEN
    const result = stateText(of(grantQueue), grantQueue.states[2] ?? { rows: [] }, words);

    // THEN
    expect(result).toBe("r の待機キュー: T2 (重み 1), T3 (重み 5), T4 (重み 3); 並べた順: T3, T4, T2");
    expect(stateText(of(grantQueue), grantQueue.states[0] ?? { rows: [] }, words)).toContain("並べた順: なし");
  });

  it("reads the values after the rows", () => {
    // WHEN
    const result = stateText(of(lockQueue), lockQueue.states[0] ?? { rows: [] }, words);

    // THEN
    expect(result).toBe("r の待機キュー: 空. トランザクション ID: T1, 暗黙のロック: T1");
  });
});

describe("stateText of a list", () => {
  const of = (form: typeof lruList) => ({ draw: "list" as const, words: form.words, scenarios: [] });

  it("reads the parts from the head, each with its name and length, the divider between them, then the values", () => {
    // WHEN
    const result = stateText(of(lruList), lruList.states[3] ?? { items: [] }, words);

    // THEN
    expect(result).toBe(
      "List from 先頭 to 末尾: New Sublist 304 ブロック: P, 303 ブロック, 境目, Old Sublist 208 ブロック: 208 ブロック. フリーリスト: 7680",
    );
  });

  it("reads a list without a divider and a unit as its boxes, and an empty list by its word", () => {
    // WHEN
    const result = [
      stateText(of(flushList), flushList.states[2] ?? { items: [] }, words),
      stateText(of(flushList), flushList.states[0] ?? { items: [] }, words),
    ];

    // THEN
    expect(result).toEqual([
      "List from 先頭 to 末尾: ページ 2 (最初の変更の LSN 150), ページ 1 (最初の変更の LSN 100)",
      "List from 先頭 to 末尾: ダーティーページなし",
    ]);
  });
});

describe("countText", () => {
  it("writes the count before the unit", () => {
    // WHEN
    const result = countText(5148, "ブロック", words);

    // THEN
    expect(result).toBe("5148 ブロック");
  });
});
