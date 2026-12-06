import { describe, expect, it } from "vite-plus/test";
import {
  nestEntries,
  type ParticipantBox,
  parseSequenceDiagram,
  type SequenceDiagram,
  type SequenceEntry,
} from "./sequence-diagram.ts";

describe("parseSequenceDiagram", () => {
  it("参加者を別名で、box を参加者のまとまりで、メッセージと注記をまとまりの中に読む", async () => {
    // GIVEN: input(string)
    const source: string = [
      "sequenceDiagram",
      "    box クライアント側",
      "        participant C as クライアント",
      "    end",
      "    box サーバー側",
      "        participant A as acceptor",
      "        participant W as worker",
      "    end",
      "    Note over A,W: 同一のプロセス",
      "    C->>A: 接続",
      "    A->>A: 受け付ける",
      "    loop 閉じるまで",
      "        C->>W: リクエスト",
      "        W-->>C: レスポンス",
      "    end",
      "    alt 成功",
      "        Note over W: 続ける",
      "    else 失敗",
      "        W-xC: 切る",
      "    end",
    ].join("\n");

    // GIVEN: output(SequenceDiagram)
    const expected: SequenceDiagram = {
      participants: [
        { id: "C", name: "クライアント" },
        { id: "A", name: "acceptor" },
        { id: "W", name: "worker" },
      ],
      boxes: [
        { name: "クライアント側", participants: ["C"] },
        { name: "サーバー側", participants: ["A", "W"] },
      ],
      nodes: [
        { kind: "note", over: ["A", "W"], text: "同一のプロセス" },
        { kind: "message", from: "C", to: "A", text: "接続", reply: false },
        { kind: "message", from: "A", to: "A", text: "受け付ける", reply: false },
        {
          kind: "block",
          block: "loop",
          branches: [
            {
              label: "閉じるまで",
              nodes: [
                { kind: "message", from: "C", to: "W", text: "リクエスト", reply: false },
                { kind: "message", from: "W", to: "C", text: "レスポンス", reply: true },
              ],
            },
          ],
        },
        {
          kind: "block",
          block: "alt",
          branches: [
            { label: "成功", nodes: [{ kind: "note", over: ["W"], text: "続ける" }] },
            { label: "失敗", nodes: [{ kind: "message", from: "W", to: "C", text: "切る", reply: false }] },
          ],
        },
      ],
    };

    // WHEN
    const result = await parseSequenceDiagram(source);

    // THEN
    expect(result).toEqual(expected);
  });

  it("読み終えた後に window を残さない", async () => {
    // GIVEN: input(string)
    const source: string = ["sequenceDiagram", "    box まとまり", "        participant A", "    end"].join("\n");

    // WHEN
    await parseSequenceDiagram(source);

    // THEN
    expect("window" in globalThis).toBe(false);
  });

  it("box を持つ図を同時に読んでも、どれも box の名前まで読み、読み終えた後に window を残さない", async () => {
    // GIVEN: input(string[])
    const sources: string[] = ["A", "B", "C", "D"].map((id) =>
      ["sequenceDiagram", `    box まとまり${id}`, `        participant ${id}`, "    end"].join("\n"),
    );

    // GIVEN: output(ParticipantBox[][])
    const expected: ParticipantBox[][] = ["A", "B", "C", "D"].map((id) => [
      { name: `まとまり${id}`, participants: [id] },
    ]);

    // WHEN
    const result = await Promise.all(sources.map((source) => parseSequenceDiagram(source)));

    // THEN
    expect(result.map((diagram) => diagram.boxes)).toEqual(expected);
    expect("window" in globalThis).toBe(false);
  });

  it("mermaid が読めない図を拒む", async () => {
    // GIVEN: input(string)
    const source: string = ["sequenceDiagram", "    loop 閉じない"].join("\n");

    // WHEN
    // THEN
    await expect(parseSequenceDiagram(source)).rejects.toThrow();
  });
});

describe("nestEntries", () => {
  it("活性化と番号づけの印をメッセージとして読まない", () => {
    // GIVEN: input(SequenceEntry[])
    const entries: SequenceEntry[] = [
      { type: 17, from: "A", message: { start: 0 } },
      { type: 0, from: "A", to: "B", message: "依頼" },
      { type: 18, from: "A", message: { start: 0 } },
    ];

    // WHEN
    const result = nestEntries(entries);

    // THEN
    expect(result).toEqual([{ kind: "message", from: "A", to: "B", text: "依頼", reply: false }]);
  });

  it("閉じないまとまりを拒む", () => {
    // GIVEN: input(SequenceEntry[])
    const entries: SequenceEntry[] = [{ type: 15, message: "あれば" }];

    // WHEN
    // THEN
    expect(() => nestEntries(entries)).toThrow("a block without its end");
  });
});
