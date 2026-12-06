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

// 開始 → opt 追加の交換 (追加) → loop 行数分 (行) → alt 成功 (成功) / 失敗 (失敗) → 終了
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

// par 送る (送信) と 受ける (受信) → rect (色付き) → critical 確保 (確保) / 確保できない (解放) → break 中断するとき (中断) → 終了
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
  it("選ぶまとまりの手前で止まり、opt では入るか飛ばすかを選ばせる", () => {
    // GIVEN: input(number[])
    const choices: number[] = [];

    // WHEN
    const result = unfold(nodes, choices);

    // THEN
    expect(texts(result)).toEqual(["開始"]);
    expect(result.ask).toEqual({ block: "opt", choices: [{ label: "追加の交換" }, { label: "", skip: true }] });
  });

  it("選んだ分岐を進み、loop はまとまりの名前を付けて 1 度通り、alt の分岐を選ばせる", () => {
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

  it("opt を飛ばし、alt の 2 つ目の分岐を選ぶと、最後まで進む", () => {
    // GIVEN: input(number[])
    const choices: number[] = [1, 1];

    // WHEN
    const result = unfold(nodes, choices);

    // THEN
    expect(texts(result)).toEqual(["開始", "行", "失敗", "終了"]);
    expect(result.asked).toEqual([1, 2]);
    expect(result.ask).toBeUndefined();
  });

  it("par は分岐を書かれた順にすべて進めて分岐の名前を付け、rect の中の手には名前を付けず、critical の分岐を選ばせる", () => {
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

  it("critical は選んだ分岐だけを進み、break では入るか飛ばすかを選ばせる", () => {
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
  it("まとまりで待つときは、選んでから次の手へ進む", () => {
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
  it("選んだまとまりの手前まで戻ると、その選択を忘れる", () => {
    // GIVEN: input(Position)
    const position: Position = { choices: [1, 0], at: 3 };

    // WHEN
    const result = stepBack(nodes, position);

    // THEN
    expect(result).toEqual({ choices: [1], at: 2 });
  });

  it("選んだまとまりより後の手から戻っても、その選択を保つ", () => {
    // GIVEN: input(Position)
    const position: Position = { choices: [1, 0], at: 4 };

    // WHEN
    const result = stepBack(nodes, position);

    // THEN
    expect(result).toEqual({ choices: [1, 0], at: 3 });
  });
});

describe("statesAfter", () => {
  it("各参加者に、送り手として最後に述べられた状態を返す", () => {
    // GIVEN: input(Visit[])
    const visits: Visit[] = unfold(nodes, [1, 0]).visits;

    // WHEN
    const result = statesAfter(visits);

    // THEN
    expect(result).toEqual(new Map([["S", "受付中"]]));
  });

  it("同じ参加者に 2 つの状態を述べる道では、後に述べた状態を返す", () => {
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
});

describe("seekTo", () => {
  it("選んでいないまとまりでは最初の分岐を選びながら進め、条件に当たる手の位置を返す", () => {
    // WHEN
    const result = seekTo(nodes, { choices: [], at: 0 }, (step) => step.text === "終了");

    // THEN
    expect(result).toEqual({ choices: [0, 0], at: 5 });
  });

  it("選んだ道の上にある手へは、その道のまま戻り、後の選択を忘れる", () => {
    // GIVEN: input(Position)
    const position: Position = { choices: [1, 1], at: 4 };

    // WHEN
    const result = seekTo(nodes, position, (step) => step.text === "開始");

    // THEN
    expect(result).toEqual({ choices: [], at: 1 });
  });

  it("どの道でも条件に当たる手がないとき、位置を変えない", () => {
    // GIVEN: input(Position)
    const position: Position = { choices: [0], at: 2 };

    // WHEN
    const result = seekTo(nodes, position, () => false);

    // THEN
    expect(result).toBe(position);
  });
});
