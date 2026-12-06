import { describe, expect, it } from "vite-plus/test";
import type { ByteTable } from "../extract/byte-tables.ts";
import type { FlowGroup } from "../extract/process-flows.ts";
import {
  allSteps,
  generatedSequenceTitles,
  groupSequences,
  openedTable,
  openingSections,
  type PageMessage,
  type PageNode,
  type PageSequence,
  sequenceTitleErrors,
  statedState,
} from "./sequences.ts";

const table = (id: string, title: string): ByteTable => ({ id, title, fields: [] });

const group: FlowGroup = {
  part: "トランザクション",
  flows: [],
  unread: [],
  sequences: [
    {
      id: "t.md#コミット",
      heading: "コミット",
      at: 12,
      diagram: {
        participants: [
          { id: "T", name: "トランザクション" },
          { id: "R", name: "redo ログ" },
        ],
        boxes: [],
        nodes: [
          {
            kind: "block",
            block: "opt",
            branches: [
              {
                label: "書いていれば",
                nodes: [{ kind: "message", from: "T", to: "R", text: "記録 (ログブロック)", reply: false }],
              },
            ],
          },
          { kind: "message", from: "T", to: "T", text: "状態をコミット済みにする", reply: false },
        ],
      },
    },
    {
      id: "t.md#処理の流れ",
      at: 3,
      diagram: { participants: [], boxes: [], nodes: [{ kind: "note", over: ["T"], text: "始まり" }] },
    },
  ],
  unreadSequences: [{ id: "t.md#起動", reason: "Parse error" }],
};

describe("generatedSequenceTitles", () => {
  it("図ごとに、見出しの名前を題名として書き出し、処理の流れの直下の図は空にする", () => {
    // WHEN
    const result = generatedSequenceTitles([group]);

    // THEN
    expect(result).toEqual({ "t.md#コミット": "コミット", "t.md#処理の流れ": "" });
  });
});

describe("sequenceTitleErrors", () => {
  it("仕様書の図の題名がない文言と、仕様書にない図の題名がある文言を挙げ、読めない図の題名は拒まない", () => {
    // GIVEN: input(Record<string, string>)
    const titles: Record<string, string> = { "t.md#コミット": "コミット", "t.md#起動": "起動", "t.md#消えた節": "" };

    // WHEN
    const result = sequenceTitleErrors([group], titles, "storage");

    // THEN
    expect(result).toEqual([
      "storage sequences: no title for t.md#処理の流れ",
      "storage sequences: t.md#消えた節 is not in the specification",
    ]);
  });
});

describe("groupSequences", () => {
  it("図に文言の題名を当て、名前の一致する表を開く封筒と、送り手の状態を、まとまりの中のメッセージにも付ける", () => {
    // GIVEN: input(Record<string, string>)
    const titles: Record<string, string> = { "t.md#コミット": "コミットの手順", "t.md#処理の流れ": "" };

    // GIVEN: input(ByteTable[])
    const tables: ByteTable[] = [table("r.md#1", "ログブロック")];

    // GIVEN: output(PageSequence)
    const expected: PageSequence = {
      id: "t.md#コミット",
      title: "コミットの手順",
      at: 12,
      participants: [
        { id: "T", name: "トランザクション" },
        { id: "R", name: "redo ログ" },
      ],
      boxes: [],
      nodes: [
        {
          kind: "block",
          block: "opt",
          branches: [
            {
              label: "書いていれば",
              nodes: [
                { kind: "message", from: "T", to: "R", text: "記録 (ログブロック)", reply: false, opens: "r.md#1" },
              ],
            },
          ],
        },
        { kind: "message", from: "T", to: "T", text: "状態をコミット済みにする", reply: false, state: "コミット済み" },
      ],
    };

    // WHEN
    const result = groupSequences(group, titles, tables);

    // THEN
    expect(result[0]).toEqual(expected);
    expect(result[1]?.title).toBe("");
  });
});

describe("openedTable", () => {
  it.each([
    ["ログブロック", "r.md#1"],
    ["ログブロック (先頭)", "r.md#1"],
    ["書き出す (ログブロック)", "r.md#1"],
    ["ログブロックを書く", undefined],
    ["書き出す (ログブロック、ヘッダー)", undefined],
  ])("メッセージ「%s」が開く表は %s", (text, expected) => {
    // GIVEN: input(ByteTable[])
    const tables: ByteTable[] = [table("r.md#1", "ログブロック"), table("r.md#2", "ヘッダー")];

    // WHEN
    const result = openedTable(text, tables);

    // THEN
    expect(result).toBe(expected);
  });

  it("同じ名前の表が 2 つ以上あれば開かない", () => {
    // GIVEN: input(ByteTable[])
    const tables: ByteTable[] = [table("a.md#1", "ヘッダー"), table("b.md#1", "ヘッダー")];

    // WHEN
    const result = openedTable("ヘッダー", tables);

    // THEN
    expect(result).toBeUndefined();
  });
});

describe("statedState", () => {
  it.each([
    ["セッションの状態をコマンド受付中にする", "コマンド受付中"],
    ["一覧から外し、状態をコミット済みにする", "コミット済み"],
    ["状態を未開始に戻す", "未開始"],
    ["undo ログの状態を書き換え、History List に入れる", undefined],
    ["状態を書き換え、一覧を空にする", undefined],
  ])("メッセージ「%s」が述べる状態は %s", (text, expected) => {
    // WHEN
    const result = statedState(text);

    // THEN
    expect(result).toBe(expected);
  });
});

describe("openingSections", () => {
  it("名前に当たるメッセージに節を開かせ、どのメッセージにも当たらない名前を返す", () => {
    // GIVEN: input(PageSequence)
    const [sequence] = groupSequences(group, {}, []);
    if (!sequence) throw new Error("no sequence");

    // WHEN
    const result = openingSections(sequence, { ログブロック: "t.md#ログブロックの値", 行: "t.md#行の値" });

    // THEN
    const [opt] = result.sequence.nodes;
    expect(opt?.kind === "block" && opt.branches[0]?.nodes[0]).toMatchObject({ opens: "t.md#ログブロックの値" });
    expect(result.unmatched).toEqual(["行"]);
  });
});

describe("allSteps", () => {
  const message = (text: string): PageMessage => ({ kind: "message", from: "S", to: "C", text, reply: false });

  it("どのブロックのどの分岐のメッセージと注記も、書かれた順に並べる", () => {
    // GIVEN
    const nodes: PageNode[] = [
      { kind: "note", over: ["S"], text: "始め" },
      {
        kind: "block",
        block: "alt",
        branches: [
          { label: "成功", nodes: [message("成功")] },
          { label: "失敗", nodes: [message("失敗")] },
        ],
      },
      message("終了"),
    ];

    // WHEN
    const result = allSteps(nodes);

    // THEN
    expect(result.map((step) => step.text)).toEqual(["始め", "成功", "失敗", "終了"]);
  });
});
