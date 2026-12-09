import { describe, expect, it } from "vite-plus/test";
import type { ByteTable } from "../extract/byte-tables.ts";
import type { FlowGroup } from "../extract/process-flows.ts";
import {
  allSteps,
  generatedSequenceTitles,
  groupSequences,
  openedSequences,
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
  states: [],
  unreadStates: [],
};

describe("generatedSequenceTitles", () => {
  it("writes out, for each diagram, its heading as its title, and an empty title for a diagram right under 処理の流れ", () => {
    // WHEN
    const result = generatedSequenceTitles([group]);

    // THEN
    expect(result).toEqual({ "t.md#コミット": "コミット", "t.md#処理の流れ": "" });
  });
});

describe("sequenceTitleErrors", () => {
  it("lists texts without a title for a diagram of the specification and texts with a title for a diagram not in it, and does not reject a title for an unread diagram", () => {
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
  it("gives the diagrams the titles of the texts, and gives messages, also inside blocks, the envelope opening the table of the same name and the sender's state", () => {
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

  it("opens no table when two or more tables have the same name", () => {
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
  it("makes the messages matching a name open its section, and returns the names matching no message", () => {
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

describe("openedSequences", () => {
  it("makes the messages that opens names in a diagram open the tables it says, and lists the names of no message", () => {
    // GIVEN
    const opens = { "t.md#コミット": { 状態をコミット済みにする: "x.md#1", 止める: "x.md#2" } };

    // WHEN
    const result = openedSequences(group, {}, [table("r.md#1", "ログブロック")], opens);

    // THEN
    const [commit, flow] = result.sequences;
    expect(commit?.nodes[1]).toMatchObject({ opens: "x.md#1", state: "コミット済み" });
    expect(flow).toEqual(groupSequences(group, {}, [])[1]);
    expect(result.unmatched).toEqual(["t.md#コミット: no message is 止める"]);
  });
});

describe("allSteps", () => {
  const message = (text: string): PageMessage => ({ kind: "message", from: "S", to: "C", text, reply: false });

  it("lists the messages and notes of every branch of every block in the order written", () => {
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
