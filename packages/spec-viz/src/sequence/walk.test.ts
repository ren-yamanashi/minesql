import { describe, expect, it } from "vite-plus/test";
import type { PageMessage, PageNode } from "../../site/sequences.ts";
import {
  type Position,
  seekTo,
  statesAfter,
  stepBack,
  stepForward,
  type Unfolded,
  unfold,
  type Visit,
} from "./walk.ts";

const message = (text: string, state?: string): PageMessage => ({
  kind: "message",
  from: "S",
  to: "C",
  text,
  reply: false,
  ...(state === undefined ? {} : { state }),
});

const nodes: PageNode[] = [
  message("開始"),
  { kind: "block", block: "opt", branches: [{ label: "追加の交換", nodes: [message("追加")] }] },
  { kind: "block", block: "loop", branches: [{ label: "行数分", nodes: [message("行")] }] },
  {
    kind: "block",
    block: "alt",
    branches: [
      { label: "成功", nodes: [message("成功", "受付中")] },
      { label: "失敗", nodes: [message("失敗")] },
    ],
  },
  message("終了"),
];

const otherBlocks: PageNode[] = [
  {
    kind: "block",
    block: "par",
    branches: [
      { label: "送る", nodes: [message("送信")] },
      { label: "受ける", nodes: [message("受信")] },
    ],
  },
  { kind: "block", block: "rect", branches: [{ label: "rgb(240, 240, 255)", nodes: [message("色付き")] }] },
  {
    kind: "block",
    block: "critical",
    branches: [
      { label: "確保", nodes: [message("確保")] },
      { label: "確保できない", nodes: [message("解放")] },
    ],
  },
  { kind: "block", block: "break", branches: [{ label: "中断するとき", nodes: [message("中断")] }] },
  message("終了"),
];

const texts = (unfolded: Unfolded) =>
  unfolded.visits.map((visit) => (visit.step.kind === "message" ? visit.step.text : ""));

describe("unfold", () => {
  it("stops before a block to choose in, and asks whether to enter or skip an opt", () => {
    // GIVEN: input(number[])
    const choices: number[] = [];

    // WHEN
    const result = unfold(nodes, choices);

    // THEN
    expect(texts(result)).toEqual(["開始"]);
    expect(result.ask).toEqual({ block: "opt", choices: [{ label: "追加の交換" }, { label: "", skip: true }] });
  });

  it("goes through the chosen branch, passes a loop once with the block's label, and asks for a branch of an alt", () => {
    // GIVEN: input(number[])
    const choices: number[] = [0];

    // GIVEN: output(Visit[])
    const expected: Visit[] = [
      { step: message("開始"), frames: [] },
      { step: message("追加"), frames: [{ block: "opt", label: "追加の交換" }] },
      { step: message("行"), frames: [{ block: "loop", label: "行数分" }] },
    ];

    // WHEN
    const result = unfold(nodes, choices);

    // THEN
    expect(result.visits).toEqual(expected);
    expect(result.asked).toEqual([1]);
    expect(result.ask).toEqual({ block: "alt", choices: [{ label: "成功" }, { label: "失敗" }] });
  });

  it("reaches the end after skipping the opt and choosing the second branch of the alt", () => {
    // GIVEN: input(number[])
    const choices: number[] = [1, 1];

    // WHEN
    const result = unfold(nodes, choices);

    // THEN
    expect(texts(result)).toEqual(["開始", "行", "失敗", "終了"]);
    expect(result.asked).toEqual([1, 2]);
    expect(result.ask).toBeUndefined();
  });

  it("goes through every branch of a par in the order written with the branch labels, gives the steps in a rect no label, and asks for a branch of a critical", () => {
    // GIVEN: input(number[])
    const choices: number[] = [];

    // GIVEN: output(Visit[])
    const expected: Visit[] = [
      { step: message("送信"), frames: [{ block: "par", label: "送る" }] },
      { step: message("受信"), frames: [{ block: "par", label: "受ける" }] },
      { step: message("色付き"), frames: [] },
    ];

    // WHEN
    const result = unfold(otherBlocks, choices);

    // THEN
    expect(result.visits).toEqual(expected);
    expect(result.ask).toEqual({ block: "critical", choices: [{ label: "確保" }, { label: "確保できない" }] });
  });

  it("goes through only the chosen branch of a critical, and asks whether to enter or skip a break", () => {
    // GIVEN: input(number[])
    const choices: number[] = [1];

    // WHEN
    const result = unfold(otherBlocks, choices);

    // THEN
    expect(texts(result)).toEqual(["送信", "受信", "色付き", "解放"]);
    expect(result.visits.at(-1)?.frames).toEqual([{ block: "critical", label: "確保できない" }]);
    expect(result.ask).toEqual({ block: "break", choices: [{ label: "中断するとき" }, { label: "", skip: true }] });
  });

  it.each([
    [
      [0, 0],
      ["送信", "受信", "色付き", "確保", "中断", "終了"],
    ],
    [
      [0, 1],
      ["送信", "受信", "色付き", "確保", "終了"],
    ],
  ])("critical と break で %j を選ぶと、%j と進む", (choices, expected) => {
    // WHEN
    const result = unfold(otherBlocks, choices);

    // THEN
    expect(texts(result)).toEqual(expected);
    expect(result.ask).toBeUndefined();
  });
});

describe("stepForward", () => {
  it("moves to the next step after the choice when waiting at a block", () => {
    // GIVEN: input(Position)
    const position: Position = { choices: [], at: 1 };

    // GIVEN: input(number)
    const choice = 0;

    // WHEN
    const result = stepForward(nodes, position, choice);

    // THEN
    expect(result).toEqual({ choices: [0], at: 2 });
  });
});

describe("stepBack", () => {
  it("forgets a choice when going back to before its block", () => {
    // GIVEN: input(Position)
    const position: Position = { choices: [1, 0], at: 3 };

    // WHEN
    const result = stepBack(nodes, position);

    // THEN
    expect(result).toEqual({ choices: [1], at: 2 });
  });

  it("keeps a choice when going back from a step after its block", () => {
    // GIVEN: input(Position)
    const position: Position = { choices: [1, 0], at: 4 };

    // WHEN
    const result = stepBack(nodes, position);

    // THEN
    expect(result).toEqual({ choices: [1, 0], at: 3 });
  });
});

describe("statesAfter", () => {
  it("returns for each participant the state last stated with it as the sender", () => {
    // GIVEN: input(Visit[])
    const visits: Visit[] = unfold(nodes, [1, 0]).visits;

    // WHEN
    const result = statesAfter(visits);

    // THEN
    expect(result).toEqual(new Map([["S", "受付中"]]));
  });

  it("returns the later state on a path that states two states of the same participant", () => {
    // GIVEN: input(Visit[])
    const visits: Visit[] = [
      { step: message("一覧から外し、状態をコミット済みにする", "コミット済み"), frames: [] },
      { step: message("状態を未開始に戻す", "未開始"), frames: [] },
    ];

    // WHEN
    const result = statesAfter(visits);

    // THEN
    expect(result).toEqual(new Map([["S", "未開始"]]));
  });

  it("returns the last badge put on a participant, whether it sends the message or not", () => {
    // GIVEN: input(Visit[])
    const visits: Visit[] = [
      { step: { ...message("切り替える"), badges: [{ participant: "I", badge: "システム" }] }, frames: [] },
      { step: message("検索する"), frames: [] },
      { step: { ...message("戻す"), badges: [{ participant: "I", badge: "アカウント" }] }, frames: [] },
    ];

    // WHEN
    const result = statesAfter(visits);

    // THEN
    expect(result).toEqual(new Map([["I", "アカウント"]]));
  });

  it("returns no state for a participant before the first badge put on it", () => {
    // GIVEN: input(Visit[])
    const visits: Visit[] = [{ step: message("検索する"), frames: [] }];

    // WHEN
    const result = statesAfter(visits);

    // THEN
    expect(result).toEqual(new Map());
  });
});

describe("seekTo", () => {
  it("goes on choosing the first branch of blocks not chosen yet, and returns the position of the step meeting the test", () => {
    // WHEN
    const result = seekTo(nodes, { choices: [], at: 0 }, (step) => step.text === "終了");

    // THEN
    expect(result).toEqual({ choices: [0, 0], at: 5 });
  });

  it("goes back along the chosen path to a step on it, forgetting the later choices", () => {
    // GIVEN: input(Position)
    const position: Position = { choices: [1, 1], at: 4 };

    // WHEN
    const result = seekTo(nodes, position, (step) => step.text === "開始");

    // THEN
    expect(result).toEqual({ choices: [], at: 1 });
  });

  it("keeps the position when no step on any path meets the test", () => {
    // GIVEN: input(Position)
    const position: Position = { choices: [0], at: 2 };

    // WHEN
    const result = seekTo(nodes, position, () => false);

    // THEN
    expect(result).toBe(position);
  });
});
